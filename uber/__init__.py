import math
import random
import threading
import time
from typing import Dict, Tuple, List

import redis

REDIS_HOST = 'localhost'
REDIS_PORT = 6379
DB = 0
DECODE = True

NUM_DRIVERS = 200            # 司机数量
UPDATE_INTERVAL_SEC = 3      # 司机上报间隔
MOVE_METERS_PER_TICK = 80    # 每次随机移动距离（米），可理解为城市道路缓慢行驶
CITY_CENTER = (-73.9855, 40.7580)  # 纽约时代广场附近 (lon, lat)
CITY_RADIUS_KM = 8           # 司机初始化分布半径
PASSENGER_QUERY_RADIUS_KM = 2.5
TOP_K = 8

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=DB, decode_responses=DECODE)
GEO_KEY = 'geo:drivers'


# ---- 简单的地理学工具函数 ----
def meters_to_lonlat_delta(meters: float, lat: float) -> Tuple[float, float]:
    """
    将在给定纬度上“向某个方向移动的直线位移（米）”近似换算为经纬度增量。
    这里先按单位向量(方向)分解，再分别换算经/纬。
    """
    # 1°纬度大约 110.54km；1°经度 ~ 111.32km * cos(lat)
    # 我们先计算在给定方向的 dx, dy（米），再折算成经纬度度数
    # 这个函数返回的是“单位向量方向的 1 米”的经纬度增量，供上层乘以米长
    lat_rad = math.radians(lat)
    dlat_per_meter = 1.0 / 110_540.0
    dlon_per_meter = 1.0 / (111_320.0 * max(0.1, math.cos(lat_rad)))  # 避免高纬度过小导致数值发散
    return dlon_per_meter * meters, dlat_per_meter * meters

def move_one_step(lon: float, lat: float, meters: float) -> Tuple[float, float]:
    """
    以随机方向移动给定米数，返回新的 (lon, lat)
    """
    bearing = random.uniform(0, 2 * math.pi)
    # 将米分解到 x/y
    dx = meters * math.cos(bearing)
    dy = meters * math.sin(bearing)
    dlon_per_meter, dlat_per_meter = meters_to_lonlat_delta(1.0, lat)
    new_lon = lon + dx * dlon_per_meter
    new_lat = lat + dy * dlat_per_meter
    return new_lon, new_lat

def random_point_in_circle(center_lon: float, center_lat: float, radius_km: float) -> Tuple[float, float]:
    """
    在圆形范围内随机一个点（均匀分布）。
    """
    # 随机半径（平方根均匀），随机角度
    rho = radius_km * 1000 * math.sqrt(random.random())
    theta = random.uniform(0, 2 * math.pi)
    dx = rho * math.cos(theta)
    dy = rho * math.sin(theta)
    dlon_per_meter, dlat_per_meter = meters_to_lonlat_delta(1.0, center_lat)
    lon = center_lon + dx * dlon_per_meter
    lat = center_lat + dy * dlat_per_meter
    return lon, lat

# ---- 司机池与模拟 ----
class DriverPool:
    def __init__(self, n: int, center: Tuple[float, float], radius_km: float):
        self.center = center
        self.radius_km = radius_km
        self.positions: Dict[str, Tuple[float, float]] = {}
        for i in range(n):
            lon, lat = random_point_in_circle(center[0], center[1], radius_km)
            self.positions[f'driver:{i+1:04d}'] = (lon, lat)

    def jitter_all(self, meters: float):
        for k, (lon, lat) in self.positions.items():
            nlon, nlat = move_one_step(lon, lat, meters)
            self.positions[k] = (nlon, nlat)

    def bulk_geoadd(self, redis_client, batch_size: int = 500):
        # 使用底层命令构造 (lon, lat, member) 平铺参数，规避 redis-py 版本对 mapping 解析导致的 DataError
        if not self.positions:
            return
        flat: List[str] = []
        count = 0
        for member, (lon, lat) in self.positions.items():
            flat.extend([lon, lat, member])  # 顺序: lon lat member
            count += 1
            if count % batch_size == 0:
                redis_client.execute_command('GEOADD', GEO_KEY, *flat)
                flat.clear()
        if flat:
            redis_client.execute_command('GEOADD', GEO_KEY, *flat)

# ---- 乘客查询 ----
def geosearch_nearest(redis_client, lon: float, lat: float, radius_km: float, k: int) -> List[dict]:
    """
    使用 GEOSEARCH 查找半径内最近 k 位司机，返回带距离/坐标的结构化结果。
    """
    # 使用底层 execute_command 是因为 redis-py 目前对 GEOSEARCH 的包装还不完全
    # 返回结构：[[member, dist, [lon, lat]], ...] （WITHCOORD WITHDIST）
    raw = redis_client.execute_command(
        'GEOSEARCH', GEO_KEY,
        'FROMLONLAT', lon, lat,
        'BYRADIUS', radius_km, 'km',
        'WITHDIST', 'WITHCOORD',
        'ASC', 'COUNT', k
    )
    results = []
    for item in raw:
        # 兼容不同返回风格（有的版本是 [member, dist, [lon, lat]]；有的是 3 元组）
        if isinstance(item, (list, tuple)) and len(item) >= 3:
            member = item[0]
            dist_km = float(item[1])
            coords = item[2]
            if isinstance(coords, (list, tuple)) and len(coords) >= 2:
                dlon = float(coords[0])
                dlat = float(coords[1])
            else:
                dlon = dlat = None
            results.append({
                'driver': member,
                'dist_km': dist_km,
                'lon': dlon,
                'lat': dlat
            })
    return results

# ---- 主流程：初始化 → 定时更新 → 示例查询 ----
def main():
    # 1) 初始化司机，写入 GEO
    print(f'Initializing {NUM_DRIVERS} drivers in ~{CITY_RADIUS_KM}km radius around Times Square...')
    pool = DriverPool(NUM_DRIVERS, CITY_CENTER, CITY_RADIUS_KM)
    r.delete(GEO_KEY)
    pool.bulk_geoadd(r)
    print('Initialization done. Start ticking...')

    # 2) 后台线程：每 3 秒随机挪动一小步，并批量更新 GEO
    stop_flag = {'stop': False}

    def tick():
        while not stop_flag['stop']:
            pool.jitter_all(MOVE_METERS_PER_TICK)
            pool.bulk_geoadd(r)
            time.sleep(UPDATE_INTERVAL_SEC)

    t = threading.Thread(target=tick, daemon=True)
    t.start()

    try:
        # 3) 主线程做一些模拟查询：随机给定乘客位置，查 TOP_K 最近司机
        for round_idx in range(1, 8):
            # 乘客在城市范围内随机出现
            plon, plat = random_point_in_circle(CITY_CENTER[0], CITY_CENTER[1], CITY_RADIUS_KM * 0.8)
            results = geosearch_nearest(r, plon, plat, PASSENGER_QUERY_RADIUS_KM, TOP_K)
            print(f'\n[Round {round_idx}] Passenger at (lon={plon:.5f}, lat={plat:.5f}), searching {PASSENGER_QUERY_RADIUS_KM}km, top {TOP_K}:')
            if not results:
                print('  No drivers nearby.')
            else:
                for i, d in enumerate(results, 1):
                    print(f"  #{i:<2} {d['driver']:<12}  dist={d['dist_km']:.3f}km  "
                          f"coord=({d['lon']:.5f},{d['lat']:.5f})")
            time.sleep(2.0)
        print('\nDemo complete. Press Ctrl+C to stop.')
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        stop_flag['stop'] = True
        t.join(timeout=1.0)
        print('Stopped.')

if __name__ == '__main__':
    main()