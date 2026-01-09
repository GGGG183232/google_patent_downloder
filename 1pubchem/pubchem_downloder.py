#!/usr/bin/env python3
"""
PubChem 多进程爬虫 - Load Balance 版本
从 CID 146467 开始无限爬取
利用 Clash 的 Load Balance 模式，自动为每个进程分配不同 IP
使用共享计数器动态分配任务，无需预先填充队列
"""

import os
import sys
import json
import time
import requests
import argparse
import random
from multiprocessing import Pool, Manager, Value
from datetime import datetime

# 禁用输出缓冲，确保实时输出
sys.stdout = os.fdopen(sys.stdout.fileno(), 'w', buffering=1)
sys.stderr = os.fdopen(sys.stderr.fileno(), 'w', buffering=1)

# ==================== 配置 ====================
# 输出目录
SAVE_DIR = r"/data/pubchem/data_pubchem"

# 状态文件（记录爬取进度）
STATUS_FILE = r"/data/pubchem/pubchem_downloder/crawl_status.json"
FAILED_CID_FILE = r"/data/pubchem/pubchem_downloder/failed_cids.json"

# Clash 代理配置（Load Balance 模式自动分配不同 IP）
CLASH_PROXY = "127.0.0.1:7890"

# 起始 CID
START_CID = 146467

# 并发配置
MAX_WORKERS = 10          # 并发进程数
REQUEST_INTERVAL_MIN = 5  # 请求间隔最小秒数
REQUEST_INTERVAL_MAX = 10  # 请求间隔最大秒数

# 重试配置
MAX_RETRIES = 3           # 单个请求最大重试次数
BASE_RETRY_DELAY = 5      # 重试基础延时（秒）

# 保存进度的间隔（每处理多少个 CID 保存一次）
SAVE_INTERVAL = 100

# 随机 User-Agent 池
USER_AGENT_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
]


def get_compound_info(cid, proxies, headers):
    """
    获取化合物信息（包括名称）
    """
    base_url = f"https://pubchem.ncbi.nlm.nih.gov/rest/pug/compound/cid/{cid}/property/Title/JSON"
    
    try:
        resp = requests.get(base_url, headers=headers, proxies=proxies, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            title = data.get('PropertyTable', {}).get('Properties', [{}])[0].get('Title', f'compound_{cid}')
            return title
        elif resp.status_code == 404:
            return None  # CID 不存在
        else:
            return f'compound_{cid}'
    except:
        return f'compound_{cid}'


def download_compound_data(cid, proxies, headers):
    """
    下载化合物完整 JSON 数据
    """
    base_url = f"https://pubchem.ncbi.nlm.nih.gov/rest/pug_view/data/compound/{cid}/JSON/?response_type=save&response_basename=COMPOUND_CID_{cid}"
    
    resp = requests.get(base_url, headers=headers, proxies=proxies, timeout=30)
    if resp.status_code == 200:
        return resp.text
    elif resp.status_code == 404:
        return None  # CID 不存在
    else:
        raise Exception(f"HTTP {resp.status_code}")


def clean_filename(name):
    """清洗文件名，移除非法字符"""
    if not name:
        return "unknown"
    # 替换非法字符
    illegal_chars = ['/', '\\', ':', '*', '?', '"', '<', '>', '|']
    clean_name = name
    for char in illegal_chars:
        clean_name = clean_name.replace(char, '_')
    return clean_name.strip()[:200]  # 限制长度


# ==================== Worker 进程主函数 ====================
def worker_process(worker_id, cid_counter, cid_lock, end_cid,
                   status_dict, status_lock, failed_cids_dict, failed_lock):
    """
    Worker 进程主函数
    使用共享计数器动态获取下一个 CID
    Clash Load Balance 模式自动分配不同 IP
    """
    print(f"[Worker-{worker_id}] 🚀 启动")
    
    # 设置代理（Clash Load Balance 模式会自动分配不同 IP）
    proxies = {
        'http': f'http://{CLASH_PROXY}',
        'https': f'http://{CLASH_PROXY}'
    }
    
    # 测试当前进程使用的 IP
    try:
        resp = requests.get("http://httpbin.org/ip", proxies=proxies, timeout=10)
        current_ip = resp.json().get('origin', 'Unknown')
        print(f"[Worker-{worker_id}] 🌐 当前 IP: {current_ip}")
    except Exception as e:
        print(f"[Worker-{worker_id}] ⚠️ 无法获取 IP: {e}")
    
    processed_count = 0
    success_count = 0
    skip_count = 0
    not_found_count = 0
    
    while True:
        # 从共享计数器获取下一个 CID（原子操作）
        with cid_lock:
            cid = cid_counter.value
            cid_counter.value += 1
        
        # 检查是否到达结束位置
        if end_cid is not None and cid >= end_cid:
            print(f"[Worker-{worker_id}] 📭 已达到结束 CID {end_cid}，退出")
            break
        
        status_key = str(cid)
        
        # 检查是否已处理
        with status_lock:
            if status_key in status_dict:
                status = status_dict[status_key]
                if status in ["completed", "not_found"]:
                    skip_count += 1
                    continue
        
        # 随机 User-Agent
        headers = {
            "User-Agent": random.choice(USER_AGENT_POOL),
            "Accept": "application/json",
        }
        
        # 重试循环
        success = False
        for retry in range(MAX_RETRIES):
            if retry > 0:
                retry_delay = BASE_RETRY_DELAY * (2 ** (retry - 1)) + random.uniform(0, 2)
                print(f"[Worker-{worker_id}] ⏳ CID={cid} 第 {retry + 1}/{MAX_RETRIES} 次重试，等待 {retry_delay:.1f}s...")
                time.sleep(retry_delay)
            
            try:
                # 1. 获取化合物名称
                drug_name = get_compound_info(cid, proxies, headers)
                
                if drug_name is None:
                    # CID 不存在
                    print(f"[Worker-{worker_id}] ⚪ 不存在 CID={cid}")
                    with status_lock:
                        status_dict[status_key] = "not_found"
                    not_found_count += 1
                    success = True
                    break
                
                drug_name_clean = clean_filename(drug_name)
                
                # 2. 检查文件是否已存在
                folder_path = os.path.join(SAVE_DIR, str(cid))
                file_path = os.path.join(folder_path, f"{drug_name_clean}.json")
                
                if os.path.exists(file_path):
                    with status_lock:
                        status_dict[status_key] = "completed"
                    skip_count += 1
                    success = True
                    break
                
                # 3. 下载完整数据
                time.sleep(random.uniform(REQUEST_INTERVAL_MIN, REQUEST_INTERVAL_MAX))
                
                data = download_compound_data(cid, proxies, headers)
                
                if data is None:
                    # CID 不存在
                    print(f"[Worker-{worker_id}] ⚪ 不存在 CID={cid} (无数据)")
                    with status_lock:
                        status_dict[status_key] = "not_found"
                    not_found_count += 1
                    success = True
                    break
                
                # 4. 保存数据
                os.makedirs(folder_path, exist_ok=True)
                with open(file_path, "w", encoding="utf-8") as f:
                    f.write(data)
                
                with status_lock:
                    status_dict[status_key] = "completed"
                
                success_count += 1
                processed_count += 1
                success = True
                
                # 每次成功都打印
                print(f"[Worker-{worker_id}] ✅ 成功 CID={cid} ({drug_name_clean})")
                
                break
                
            except requests.exceptions.Timeout:
                print(f"[Worker-{worker_id}] ⏱️ CID={cid} 请求超时")
                continue
            except requests.exceptions.RequestException as e:
                print(f"[Worker-{worker_id}] 🌐 CID={cid} 网络错误: {e}")
                continue
            except Exception as e:
                print(f"[Worker-{worker_id}] ❌ CID={cid} 错误: {e}")
                continue
        
        # 所有重试都失败
        if not success:
            print(f"[Worker-{worker_id}] ❌ 失败 CID={cid} (重试 {MAX_RETRIES} 次后失败)")
            with failed_lock:
                failed_cids_dict[status_key] = {
                    "error": "All retries failed",
                    "timestamp": datetime.now().isoformat(),
                    "worker_id": worker_id
                }
        
        # 请求间隔
        time.sleep(random.uniform(REQUEST_INTERVAL_MIN, REQUEST_INTERVAL_MAX))
    
    print(f"[Worker-{worker_id}] 🏁 完成，处理: {processed_count}，成功: {success_count}，跳过: {skip_count}，不存在: {not_found_count}")
    return processed_count


def save_progress(status_dict, failed_cids_dict):
    """保存进度"""
    # 保存状态
    final_status = dict(status_dict)
    if os.path.exists(STATUS_FILE):
        try:
            with open(STATUS_FILE, 'r', encoding='utf-8') as f:
                existing = json.load(f)
            existing.update(final_status)
            final_status = existing
        except:
            pass
    
    with open(STATUS_FILE, 'w', encoding='utf-8') as f:
        json.dump(final_status, f, ensure_ascii=False)
    
    # 保存失败记录
    if failed_cids_dict:
        failed = dict(failed_cids_dict)
        if os.path.exists(FAILED_CID_FILE):
            try:
                with open(FAILED_CID_FILE, 'r', encoding='utf-8') as f:
                    existing = json.load(f)
                existing.update(failed)
                failed = existing
            except:
                pass
        
        with open(FAILED_CID_FILE, 'w', encoding='utf-8') as f:
            json.dump(failed, f, ensure_ascii=False, indent=2)


def get_last_processed_cid():
    """获取上次处理到的最大 CID"""
    if os.path.exists(STATUS_FILE):
        try:
            with open(STATUS_FILE, 'r', encoding='utf-8') as f:
                status = json.load(f)
            if status:
                max_cid = max(int(k) for k in status.keys())
                return max_cid
        except:
            pass
    return START_CID - 1


# ==================== 主程序 ====================
def main():
    parser = argparse.ArgumentParser(description='PubChem 多进程爬虫 - Load Balance 版本')
    parser.add_argument('--workers', type=int, default=MAX_WORKERS, help='并发进程数')
    parser.add_argument('--start', type=int, default=None, help='起始 CID（默认从上次进度继续）')
    parser.add_argument('--end', type=int, default=None, help='结束 CID（默认无限）')
    parser.add_argument('--no-proxy', action='store_true', help='不使用代理')
    parser.add_argument('--resume', action='store_true', help='从上次进度继续')
    args = parser.parse_args()
    
    print("=" * 70)
    print("PubChem 多进程爬虫 - Load Balance 版本")
    print("=" * 70)
    print(f"[配置] Clash 代理: {CLASH_PROXY}")
    print(f"[配置] 保存目录: {SAVE_DIR}")
    print(f"[配置] 并发进程数: {args.workers}")
    
    # 创建目录
    os.makedirs(SAVE_DIR, exist_ok=True)
    os.makedirs(os.path.dirname(STATUS_FILE), exist_ok=True)
    
    # 测试代理连通性（带重试）
    if not args.no_proxy:
        print("\n[测试] 检测 Clash 代理 (Load Balance 模式)...")
        proxies = {'http': f'http://{CLASH_PROXY}', 'https': f'http://{CLASH_PROXY}'}
        proxy_ok = False
        
        for attempt in range(3):
            try:
                resp = requests.get("http://httpbin.org/ip", proxies=proxies, timeout=15)
                if resp.status_code == 200:
                    try:
                        ip_info = resp.json().get('origin', 'Unknown')
                        print(f"[测试] ✅ 代理连通，当前 IP: {ip_info}")
                        proxy_ok = True
                        break
                    except json.JSONDecodeError:
                        print(f"[测试] ⚠️ 第 {attempt + 1} 次尝试：响应格式异常，重试...")
                else:
                    print(f"[测试] ⚠️ 第 {attempt + 1} 次尝试：状态码 {resp.status_code}，重试...")
            except requests.exceptions.Timeout:
                print(f"[测试] ⚠️ 第 {attempt + 1} 次尝试：超时，重试...")
            except requests.exceptions.ConnectionError:
                print(f"[测试] ⚠️ 第 {attempt + 1} 次尝试：连接失败，重试...")
            except Exception as e:
                print(f"[测试] ⚠️ 第 {attempt + 1} 次尝试失败: {e}")
            
            if attempt < 2:
                time.sleep(2)
        
        if not proxy_ok:
            print("[测试] ❌ 代理测试多次失败")
            print("[提示] 请检查 Clash 是否运行，或使用 --no-proxy 参数")
            print("[提示] 也可以忽略测试直接运行，代理可能实际可用")
            user_input = input("[询问] 是否忽略测试继续运行？(y/N): ").strip().lower()
            if user_input != 'y':
                return
            print("[继续] 忽略代理测试，继续执行...")
    
    # 确定起始 CID
    if args.start is not None:
        start_cid = args.start
    elif args.resume:
        start_cid = get_last_processed_cid() + 1
        print(f"[恢复] 从 CID {start_cid} 继续")
    else:
        start_cid = START_CID
    
    end_cid = args.end
    
    print(f"\n[开始] 起始 CID: {start_cid}")
    if end_cid:
        print(f"[结束] 结束 CID: {end_cid}")
    else:
        print("[模式] 无限爬取模式")
    
    print("-" * 70)
    
    # 使用 Manager 创建共享资源
    manager = Manager()
    
    # 共享计数器（当前要处理的 CID）
    cid_counter = manager.Value('i', start_cid)
    cid_lock = manager.Lock()
    
    # 共享状态字典
    status_dict = manager.dict()
    status_lock = manager.Lock()
    failed_cids_dict = manager.dict()
    failed_lock = manager.Lock()
    
    # 加载已有状态
    if os.path.exists(STATUS_FILE):
        try:
            with open(STATUS_FILE, 'r', encoding='utf-8') as f:
                existing_status = json.load(f)
            for k, v in existing_status.items():
                status_dict[k] = v
            print(f"[状态] 已加载 {len(existing_status)} 条爬取状态")
        except:
            pass
    
    print(f"\n[开始] 启动 {args.workers} 个 Worker 进程...")
    print("[模式] 共享计数器动态分配任务，无需预先填充队列")
    print("-" * 70)
    
    # 使用进程池
    try:
        with Pool(processes=args.workers) as pool:
            worker_args = [
                (i, cid_counter, cid_lock, end_cid,
                 status_dict, status_lock, failed_cids_dict, failed_lock)
                for i in range(args.workers)
            ]
            
            results = pool.starmap(worker_process, worker_args)
            total_processed = sum(results)
            
    except KeyboardInterrupt:
        print("\n⚠️ 用户中断，正在保存进度...")
        save_progress(status_dict, failed_cids_dict)
        print(f"[保存] 进度已保存到 {STATUS_FILE}")
        return
    
    # 保存进度
    save_progress(status_dict, failed_cids_dict)
    
    # 统计
    print(f"\n[完成]")
    print(f"  → 处理: {total_processed} 个")
    print(f"  → 失败: {len(failed_cids_dict)} 个")
    
    print("\n" + "=" * 70)
    print("爬取完成!")
    print(f"  → 状态保存到: {STATUS_FILE}")
    print(f"  → 数据保存到: {SAVE_DIR}")
    print("=" * 70)


if __name__ == "__main__":
    main()
