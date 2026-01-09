#!/usr/bin/env python3
"""
Google Patents 多进程爬虫 - 失败 CID 重爬版本 v2.2
根据 failed_cids.json 文件中的失败 CID 进行重爬
利用 Clash 的 Load Balance 模式，自动为每个进程分配不同 IP
"""

import os
import json
import time
import urllib.parse
import random
import requests
import re
import argparse
from multiprocessing import Pool, Manager
from queue import Empty
from datetime import datetime

from selenium.webdriver.common.by import By
from selenium.common.exceptions import TimeoutException
from seleniumbase import SB

# ==================== 配置 ====================
# 失败 CID 记录文件（输入）
FAILED_CID_FILE = r"/data/pubchem/google_patent20251226/statue/failed_cids_v2.2.json"

# 原始药物目录文件（用于获取 drug_name）
DRUG_CATALOGUE_FILE = r"/data/pubchem/google_patent_cjj/drug_catalogue20251220.json"

# 输出目录
SAVE_DIR = r"/data/pubchem/google_patent_cjj_save_multiprocess_v2.2.1"

# 状态和日志文件
STATUS_FILE = r"/data/pubchem/google_patent_cjj/logs/crawl_status_v2.2.1.json"
NEW_FAILED_CID_FILE = r"/data/pubchem/google_patent_cjj/logs/failed_cids_v2.2.1.json"

# Clash 代理配置（负载均衡模式）
CLASH_PROXY = "127.0.0.1:7890"  # Clash HTTP 代理端口

# 并发配置
MAX_WORKERS = 5   # 并发进程数（降低以减少被封风险）
REQUEST_INTERVAL_MIN = 60  # 请求间隔最小秒数（增加间隔）
REQUEST_INTERVAL_MAX = 90  # 请求间隔最大秒数

# 重试配置
MAX_RETRIES = 3         # 单个请求最大重试次数
BASE_RETRY_DELAY = 120  # 重试基础延时（秒），指数增长：120s, 240s, 480s

# 随机 User-Agent 池
USER_AGENT_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Firefox/89.0 Safari/537.36",
]

# 合成关键词列表
SYNTHETIC_KEYWORDS = [
    "synthesis",
    "preparation",
    "making",
    "合成",
    "Process"
]


# ==================== 构建查询字符串 ====================
def build_patent_query(drug_name, iupac_name, keywords):
    """构建布尔查询字符串"""
    drugs_query = f'"{drug_name}"'
    keywords_query = "(" + " OR ".join(f'"{kw}"' for kw in keywords) + ")"
    return f"{drugs_query} AND {keywords_query}"


# ==================== 解析专利响应 ====================
def parse_patent_response(page_source, worker_id, pubchem_cid, failed_cids_dict, failed_lock):
    """
    解析专利响应数据
    如果遇到 JSON 解析错误，记录 CID 到失败列表
    """
    try:
        json_text = None
        if page_source.startswith("<pre"):
            start_idx = page_source.find("{")
            end_idx = page_source.rfind("}")
            if start_idx != -1 and end_idx != -1:
                json_text = page_source[start_idx:end_idx+1]
        elif page_source.startswith("{"):
            json_text = page_source
        else:
            match = re.search(r"(\{.*\})", page_source, re.DOTALL)
            if match:
                json_text = match.group(1)
        
        if not json_text:
            print(f"[Worker-{worker_id}] 警告：无法找到 JSON 数据")
            return []
        
        data = json.loads(json_text)
        clusters = data.get("results", {}).get("cluster", [])
        patents = []
        
        for cluster in clusters:
            for item in cluster.get("result", []):
                patent_info = item.get("patent", {})
                patents.append({
                    "publication_number": patent_info.get("publication_number"),
                    "title": patent_info.get("title"),
                    "snippet": patent_info.get("snippet"),
                    "priority_date": patent_info.get("priority_date"),
                    "filing_date": patent_info.get("filing_date"),
                    "grant_date": patent_info.get("grant_date"),
                    "publication_date": patent_info.get("publication_date"),
                    "inventor": patent_info.get("inventor"),
                    "assignee": patent_info.get("assignee"),
                    "pdf": f"https://patentimages.storage.googleapis.com/{patent_info.get('pdf')}" if patent_info.get('pdf') else None,
                })
        
        return patents
        
    except json.JSONDecodeError as e:
        error_msg = str(e)
        print(f"[Worker-{worker_id}] ❌ JSON 解析错误 (CID={pubchem_cid}): {error_msg}")
        
        # 记录失败的 CID
        with failed_lock:
            failed_cids_dict[str(pubchem_cid)] = {
                "error": error_msg,
                "timestamp": datetime.now().isoformat(),
                "worker_id": worker_id
            }
        
        return []
        
    except Exception as e:
        print(f"[Worker-{worker_id}] 解析响应失败 (CID={pubchem_cid}): {e}")
        return []


# ==================== Worker 进程主函数 ====================
def worker_process(worker_id, task_queue, status_dict, status_lock, 
                   failed_cids_dict, failed_lock):
    """
    Worker 进程主函数
    每个 Worker 独立运行，Clash 负载均衡自动分配不同 IP
    """
    print(f"[Worker-{worker_id}] 🚀 启动")
    
    # 测试当前进程使用的 IP
    try:
        proxies = {'http': f'http://{CLASH_PROXY}', 'https': f'http://{CLASH_PROXY}'}
        resp = requests.get("http://httpbin.org/ip", proxies=proxies, timeout=10)
        current_ip = resp.json().get('origin', 'Unknown')
        print(f"[Worker-{worker_id}] 🌐 当前 IP: {current_ip}")
    except Exception as e:
        print(f"[Worker-{worker_id}] ⚠️ 无法获取 IP: {e}")
    
    processed_count = 0
    
    while True:
        try:
            # 从队列获取任务（非阻塞，超时 5 秒）
            item = task_queue.get(timeout=5)
        except Empty:
            # 队列空了，检查是否真的没有更多任务
            if task_queue.empty():
                print(f"[Worker-{worker_id}] 📭 队列为空，退出")
                break
            continue
        
        drug_name = item.get("drug_name", "").strip()
        pubchem_cid = item.get("pubchem_cid")
        
        if not drug_name or not pubchem_cid:
            continue
        
        status_key = str(pubchem_cid)
        
        # 检查是否已爬取
        with status_lock:
            if status_key in status_dict and status_dict[status_key] == "completed":
                print(f"[Worker-{worker_id}] CID={pubchem_cid} 已爬取，跳过")
                continue
        
        print(f"\n[Worker-{worker_id}] 🎯 开始处理: CID={pubchem_cid} ({drug_name[:60]})")
        
        # 重试循环
        success = False
        for retry in range(MAX_RETRIES):
            if retry > 0:
                # 指数退避：120s, 240s, 480s...
                retry_delay = BASE_RETRY_DELAY * (2 ** (retry - 1)) + random.uniform(0, 60)
                print(f"[Worker-{worker_id}] ⏳ 第 {retry + 1}/{MAX_RETRIES} 次重试，等待 {retry_delay:.0f} 秒...")
                time.sleep(retry_delay)
            
            random_user_agent = random.choice(USER_AGENT_POOL)
            
            try:
                # 使用 SB 上下文管理器
                sb_kwargs = {
                    'uc': True,
                    'xvfb': True,
                    'agent': random_user_agent,
                    'proxy': CLASH_PROXY,  # 使用 Clash 代理，自动负载均衡
                }
                
                with SB(**sb_kwargs) as sb:
                    # 使用药物名称作为 IUPAC（简化处理）
                    iupac_name = drug_name
                    
                    # 构建查询
                    query_str = build_patent_query(drug_name, iupac_name, SYNTHETIC_KEYWORDS)
                    print(f"[Worker-{worker_id}] 查询语句: {query_str[:80]}...")
                    
                    # 构建 XHR URL
                    query_with_plus = query_str.replace(" ", "+")
                    full_encoded_q = urllib.parse.quote(query_with_plus, safe='()+-"')
                    url_param_part = f"q={full_encoded_q}"
                    final_url_param = urllib.parse.quote_plus(url_param_part)
                    search_url = f"https://patents.google.com/xhr/query?url={final_url_param}"
                    
                    # 访问页面（Clash 会自动分配 IP）
                    sb.uc_open_with_reconnect(search_url, reconnect_time=4)
                    
                    # 处理验证码
                    try:
                        if sb.is_element_present("iframe[title*='challenge']"):
                            sb.switch_to_frame("iframe[title*='challenge']")
                            if sb.is_element_present("#checkbox"):
                                sb.click("#checkbox")
                            sb.switch_to_default_content()
                    except:
                        pass
                    
                    # 等待页面加载（增加等待时间）
                    time.sleep(random.uniform(3, 6))
                    
                    # 提取数据
                    page_source = sb.get_page_source().strip()
                    
                    # 检查是否被反爬限制（页面内容异常）
                    if len(page_source) < 100 or "error" in page_source.lower()[:200]:
                        print(f"[Worker-{worker_id}] ⚠️ 页面内容异常，可能被限制，触发重试...")
                        continue
                    
                    # 解析专利数据
                    patents = parse_patent_response(page_source, worker_id, pubchem_cid, 
                                                    failed_cids_dict, failed_lock)
                    
                    # 保存结果
                    cid_folder = str(pubchem_cid)
                    drug_folder = os.path.join(SAVE_DIR, cid_folder)
                    os.makedirs(drug_folder, exist_ok=True)
                    
                    result_file = os.path.join(drug_folder, "patents_results.json")
                    
                    save_data = {
                        "pubchem_cid": pubchem_cid,
                        "drug_name": drug_name,
                        "iupac_name": iupac_name,
                        "query": query_str,
                        "results_count": len(patents) if patents else 0,
                        "results": patents or [],
                        "crawl_time": datetime.now().isoformat(),
                        "worker_id": worker_id
                    }
                    
                    # 合并或保存数据
                    if os.path.exists(result_file) and patents:
                        with open(result_file, 'r', encoding='utf-8') as f:
                            existing_data = json.load(f)
                        existing_pubs = {p.get("publication_number") for p in existing_data.get("results", [])}
                        new_patents = [p for p in patents if p.get("publication_number") not in existing_pubs]
                        if new_patents:
                            existing_data["results"].extend(new_patents)
                            existing_data["results_count"] = len(existing_data["results"])
                            with open(result_file, "w", encoding="utf-8") as f:
                                json.dump(existing_data, f, ensure_ascii=False, indent=2)
                    else:
                        with open(result_file, "w", encoding="utf-8") as f:
                            json.dump(save_data, f, ensure_ascii=False, indent=2)
                    
                    print(f"[Worker-{worker_id}] ✅ CID={pubchem_cid} 完成，找到 {len(patents) if patents else 0} 条专利")
                    
                    # 更新状态
                    with status_lock:
                        status_dict[status_key] = "completed"
                    
                    processed_count += 1
                    success = True
                    break  # 成功，跳出重试循环
                    
            except Exception as e:
                print(f"[Worker-{worker_id}] ❌ CID={pubchem_cid} 第 {retry + 1} 次尝试失败: {e}")
                import traceback
                traceback.print_exc()
                
                # 如果还有重试次数，继续
                if retry < MAX_RETRIES - 1:
                    continue
        
        # 所有重试都失败
        if not success:
            print(f"[Worker-{worker_id}] ❌ CID={pubchem_cid} 所有 {MAX_RETRIES} 次重试都失败")
            # 记录失败的 CID
            with failed_lock:
                failed_cids_dict[str(pubchem_cid)] = {
                    "error": "All retries failed",
                    "timestamp": datetime.now().isoformat(),
                    "worker_id": worker_id
                }
        
        # 每个请求后等待 5-10 秒，避免被封
        delay = random.uniform(REQUEST_INTERVAL_MIN, REQUEST_INTERVAL_MAX)
        print(f"[Worker-{worker_id}] 💤 等待 {delay:.1f} 秒后继续...")
        time.sleep(delay)
    
    print(f"[Worker-{worker_id}] 🏁 完成，共处理 {processed_count} 个任务")
    return processed_count


# ==================== 主程序 ====================
def main():
    parser = argparse.ArgumentParser(description='Google Patents 多进程爬虫 - 失败 CID 重爬版本 v2.2')
    parser.add_argument('--workers', type=int, default=MAX_WORKERS, help='并发进程数')
    parser.add_argument('--start', type=int, default=0, help='起始索引')
    parser.add_argument('--end', type=int, default=None, help='结束索引')
    parser.add_argument('--no-proxy', action='store_true', help='不使用代理')
    parser.add_argument('--failed-file', type=str, default=FAILED_CID_FILE, help='失败 CID 文件路径')
    args = parser.parse_args()
    
    print("=" * 70)
    print("Google Patents 多进程爬虫 - 失败 CID 重爬版本 v2.2")
    print("=" * 70)
    print(f"[配置] Clash 代理: {CLASH_PROXY}")
    print(f"[配置] 请求间隔: {REQUEST_INTERVAL_MIN}-{REQUEST_INTERVAL_MAX} 秒")
    print(f"[配置] 失败 CID 文件: {args.failed_file}")
    
    # 测试代理连通性
    if not args.no_proxy:
        print("\n[测试] 检测 Clash 代理负载均衡...")
        try:
            proxies = {'http': f'http://{CLASH_PROXY}', 'https': f'http://{CLASH_PROXY}'}
            resp = requests.get("http://httpbin.org/ip", proxies=proxies, timeout=10)
            print(f"[测试] ✅ 代理连通，当前 IP: {resp.json().get('origin')}")
        except Exception as e:
            print(f"[测试] ❌ 代理连接失败: {e}")
            print("[提示] 请检查 Clash 是否运行，或使用 --no-proxy 参数")
            return
    
    # 加载失败的 CID 文件
    if not os.path.exists(args.failed_file):
        print(f"❌ 找不到失败 CID 文件: {args.failed_file}")
        return
    
    with open(args.failed_file, 'r', encoding='utf-8') as f:
        failed_cids_data = json.load(f)
    
    failed_cid_set = set(failed_cids_data.keys())
    print(f"\n[输入] 从失败记录文件加载了 {len(failed_cid_set)} 个失败的 CID")
    
    # 加载药物目录以获取 drug_name
    if not os.path.exists(DRUG_CATALOGUE_FILE):
        print(f"❌ 找不到药物目录文件: {DRUG_CATALOGUE_FILE}")
        return
    
    with open(DRUG_CATALOGUE_FILE, 'r', encoding='utf-8') as f:
        drug_catalogue = json.load(f)
    
    # 构建 CID -> drug_name 映射
    cid_to_drug = {}
    for item in drug_catalogue:
        cid = str(item.get("pubchem_cid"))
        drug_name = item.get("drug_name", "").strip()
        if cid and drug_name:
            cid_to_drug[cid] = drug_name
    
    print(f"[映射] 药物目录共有 {len(cid_to_drug)} 个药物")
    
    # 创建输出目录
    os.makedirs(SAVE_DIR, exist_ok=True)
    os.makedirs(os.path.dirname(STATUS_FILE), exist_ok=True)
    
    # 构建任务数据（只包含失败的 CID）
    processed_data = []
    missing_drug_names = []
    
    for cid in failed_cid_set:
        drug_name = cid_to_drug.get(cid)
        if drug_name:
            # 处理分号分隔的药物名称
            if ";" in drug_name:
                drug_list = [name.strip() for name in drug_name.split(";")]
                for name in drug_list:
                    if name:
                        processed_data.append({
                            "pubchem_cid": int(cid) if cid.isdigit() else cid,
                            "drug_name": name
                        })
            else:
                processed_data.append({
                    "pubchem_cid": int(cid) if cid.isdigit() else cid,
                    "drug_name": drug_name
                })
        else:
            missing_drug_names.append(cid)
    
    if missing_drug_names:
        print(f"[警告] 有 {len(missing_drug_names)} 个 CID 在药物目录中找不到对应的 drug_name")
        if len(missing_drug_names) <= 10:
            print(f"[警告] 缺失的 CID: {missing_drug_names}")
    
    # 切片数据
    end_idx = args.end if args.end else len(processed_data)
    processed_data = processed_data[args.start:end_idx]
    
    print(f"\n[配置] 待处理任务数: {len(processed_data)}")
    print(f"[配置] 并发进程数: {args.workers}")
    print(f"[配置] 数据范围: {args.start} - {end_idx}")
    print(f"[配置] 保存目录: {SAVE_DIR}")
    print("-" * 70)
    
    # 使用 Manager 创建共享资源
    manager = Manager()
    status_dict = manager.dict()
    status_lock = manager.Lock()
    failed_cids_dict = manager.dict()
    failed_lock = manager.Lock()
    
    # 创建任务队列
    task_queue = manager.Queue()
    
    # 将任务放入队列
    for item in processed_data:
        task_queue.put(item)
    
    print(f"[任务队列] 已添加 {task_queue.qsize()} 个任务")
    
    # 加载已有状态
    if os.path.exists(STATUS_FILE):
        with open(STATUS_FILE, 'r', encoding='utf-8') as f:
            existing_status = json.load(f)
            for k, v in existing_status.items():
                status_dict[k] = v
        print(f"[状态] 已加载 {len(existing_status)} 条爬取状态")
    
    print(f"\n[开始] 启动 {args.workers} 个 Worker 进程...")
    print("[模式] Clash 负载均衡 - 每个进程自动分配不同 IP")
    print("-" * 70)
    
    # 使用进程池
    total_processed = 0
    try:
        with Pool(processes=args.workers) as pool:
            # 创建 Worker 任务
            worker_args = [
                (i, task_queue, status_dict, status_lock, failed_cids_dict, failed_lock)
                for i in range(args.workers)
            ]
            
            # 启动所有 Worker
            results = pool.starmap(worker_process, worker_args)
            
            total_processed = sum(results)
            
    except KeyboardInterrupt:
        print("\n⚠️ 用户中断，正在保存进度...")
    
    # 保存状态（追加模式：合并已有状态）
    final_status = dict(status_dict)
    if os.path.exists(STATUS_FILE):
        try:
            with open(STATUS_FILE, 'r', encoding='utf-8') as f:
                existing_status = json.load(f)
            existing_status.update(final_status)
            final_status = existing_status
        except:
            pass
    with open(STATUS_FILE, 'w', encoding='utf-8') as f:
        json.dump(final_status, f, ensure_ascii=False, indent=2)
    
    # 保存仍然失败的 CID 列表
    still_failed_cids = dict(failed_cids_dict)
    if still_failed_cids:
        with open(NEW_FAILED_CID_FILE, 'w', encoding='utf-8') as f:
            json.dump(still_failed_cids, f, ensure_ascii=False, indent=2)
        print(f"\n[失败记录] 共 {len(still_failed_cids)} 个 CID 仍然失败，已保存到: {NEW_FAILED_CID_FILE}")
    
    print("\n" + "=" * 70)
    print("爬取完成!")
    print(f"  → 本次处理: {total_processed} 个药物")
    print(f"  → 状态保存到: {STATUS_FILE}")
    print(f"  → 数据保存到: {SAVE_DIR}")
    if still_failed_cids:
        print(f"  → 仍然失败的 CID 保存到: {NEW_FAILED_CID_FILE}")
    print("=" * 70)


if __name__ == "__main__":
    main()

