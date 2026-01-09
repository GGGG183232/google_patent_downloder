import os
import json
import csv
import patent_stil  # 假设这是你自定义的包
import time
import random
from multiprocessing import Pool, Manager, Lock
import filelock

# ================= 配置区域 =================
INPUT_DIR = r"/data/pubchem/google_patent_cjj/111"
OUTPUT_DIR = r"/data/pubchem/google_patent_cjj/222"  # PDF保存根目录
PROCESS_NUM = 10  # 进程数量，根据电脑配置调整
MAX_RETRIES = 3  # 单个专利最大重试次数
FAILED_PATENTS_FILE = r"/data/pubchem/google_patent_cjj/111/111.json"  # 失败专利保存路径
SUCCESS_PATENTS_FILE = r"/data/pubchem/google_patent_cjj/success_patents.json"  # 成功专利保存路径

# CSV列定义（所有属性）
CSV_COLUMNS = [
    'pubchem_cid',           # PubChem CID
    'publication_number',     # 专利公开号
    'title',                  # 标题
    'abstract',               # 摘要
    'inventors',              # 发明人
    'application_number',     # 申请号
    'publication_date',       # 公开日期
    'pdf_url',                # PDF链接
    'assignee_current',       # 当前受让人
    'claims_texts',           # 权利要求文本
    'descriptions',           # 详细描述
    'events',                 # 事件（JSON格式）
    'classifications',        # 分类（JSON格式）
    'patent_citations',       # 专利引用（JSON格式）
    'non_patent_citations',   # 非专利引用（JSON格式）
    'city_bys',               # 被引用（JSON格式）
    'similar_documents',      # 相似文档（JSON格式）
    'legal_events',           # 法律事件（JSON格式）
    'concepts',               # 概念（JSON格式）
    'pdf_save_path',          # PDF保存路径
    'download_time'           # 下载时间
]

# ================= 功能函数 =================

def load_success_patents():
    """
    加载已成功下载的专利列表
    返回一个set，格式为 {(cid, publication_number), ...}
    """
    if not os.path.exists(SUCCESS_PATENTS_FILE):
        return set()
    
    try:
        with open(SUCCESS_PATENTS_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        success_set = set()
        for item in data.get("results", []):
            cid = item.get("pubchem_cid")
            pub_num = item.get("publication_number")
            if cid and pub_num:
                success_set.add((str(cid), pub_num))
        
        return success_set
    except (json.JSONDecodeError, IOError) as e:
        print(f"[警告] 读取成功专利文件失败: {e}")
        return set()


def save_success_patent(pubchem_cid, publication_number):
    """
    将下载成功的专利信息实时保存到JSON文件
    使用文件锁确保多进程安全
    """
    lock_file = SUCCESS_PATENTS_FILE + ".lock"
    
    with filelock.FileLock(lock_file):
        # 读取现有数据
        if os.path.exists(SUCCESS_PATENTS_FILE):
            try:
                with open(SUCCESS_PATENTS_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
            except (json.JSONDecodeError, IOError):
                data = {"results": []}
        else:
            data = {"results": []}
        
        # 添加新的成功记录
        new_entry = {
            "pubchem_cid": pubchem_cid,
            "publication_number": publication_number,
            "download_time": time.strftime("%Y-%m-%d %H:%M:%S")
        }
        
        # 检查是否已存在，避免重复
        exists = False
        for item in data["results"]:
            if item.get("pubchem_cid") == pubchem_cid and item.get("publication_number") == publication_number:
                exists = True
                break
        
        if not exists:
            data["results"].append(new_entry)
            
            # 写入文件
            with open(SUCCESS_PATENTS_FILE, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            
            print(f"[记录成功] 已保存到 success_patents.json: CID:{pubchem_cid} - {publication_number}")


def save_failed_patent(pubchem_cid, publication_number):
    """
    将下载失败的专利信息实时保存到JSON文件
    使用文件锁确保多进程安全
    """
    lock_file = FAILED_PATENTS_FILE + ".lock"
    
    with filelock.FileLock(lock_file):
        # 读取现有数据
        if os.path.exists(FAILED_PATENTS_FILE):
            try:
                with open(FAILED_PATENTS_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
            except (json.JSONDecodeError, IOError):
                data = {"results": []}
        else:
            data = {"results": []}
        
        # 添加新的失败记录
        new_entry = {
            "pubchem_cid": pubchem_cid,
            "publication_number": publication_number
        }
        
        # 检查是否已存在，避免重复
        exists = False
        for item in data["results"]:
            if item.get("pubchem_cid") == pubchem_cid and item.get("publication_number") == publication_number:
                exists = True
                break
        
        if not exists:
            data["results"].append(new_entry)
            
            # 写入文件
            with open(FAILED_PATENTS_FILE, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            
            print(f"[记录失败] 已保存到 failed_patents.json: CID:{pubchem_cid} - {publication_number}")


def save_patent_info_to_csv(cid, res, pdf_save_path):
    """
    将专利信息追加写入CSV文件
    每个CID一个CSV文件
    """
    csv_dir = os.path.join(OUTPUT_DIR, str(cid))
    os.makedirs(csv_dir, exist_ok=True)
    csv_path = os.path.join(csv_dir, f"{cid}_patents_info.csv")
    
    lock_file = csv_path + ".lock"
    
    with filelock.FileLock(lock_file):
        # 检查文件是否存在，决定是否写入表头
        file_exists = os.path.exists(csv_path)
        
        # 构建行数据
        row_data = {
            'pubchem_cid': cid,
            'publication_number': res.publication_number,
            'title': res.title,
            'abstract': res.abstract,
            'inventors': res.inventors,
            'application_number': res.application_number,
            'publication_date': res.publication_date,
            'pdf_url': res.pdf_url,
            'assignee_current': res.assignee_current,
            'claims_texts': res.claims_texts,
            'descriptions': res.descriptions,
            # 列表类型的属性转换为JSON字符串
            'events': json.dumps(res.events, ensure_ascii=False) if res.events else '',
            'classifications': json.dumps(res.classifications, ensure_ascii=False) if res.classifications else '',
            'patent_citations': json.dumps(res.patent_citations, ensure_ascii=False) if res.patent_citations else '',
            'non_patent_citations': json.dumps(res.non_patent_citations, ensure_ascii=False) if res.non_patent_citations else '',
            'city_bys': json.dumps(res.city_bys, ensure_ascii=False) if res.city_bys else '',
            'similar_documents': json.dumps(res.similar_documents, ensure_ascii=False) if res.similar_documents else '',
            'legal_events': json.dumps(res.legal_events, ensure_ascii=False) if res.legal_events else '',
            'concepts': json.dumps(res.concepts, ensure_ascii=False) if res.concepts else '',
            'pdf_save_path': pdf_save_path,
            'download_time': time.strftime("%Y-%m-%d %H:%M:%S")
        }
        
        with open(csv_path, 'a', newline='', encoding='utf-8-sig') as f:
            writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
            
            # 如果文件不存在，写入表头
            if not file_exists:
                writer.writeheader()
            
            writer.writerow(row_data)
        
        print(f"[CSV保存] CID:{cid} - {res.publication_number} -> {csv_path}")


def process_one_patent(args):
    """
    单个专利处理的工作函数（使用本地IP，不使用代理）
    """
    patent_number, cid, pdf_dir, success_patents_set = args
    
    patent_clean = patent_number.replace("-", "")
    
    # 检查是否已成功下载过
    if (str(cid), patent_number) in success_patents_set:
        print(f"[跳过] CID:{cid} - {patent_clean} 已成功下载过，跳过")
        return True  # 返回True表示已处理
    
    print(f"[CID:{cid}] 开始处理: {patent_clean}")
    
    current_retry = 0
    success = False
    
    while current_retry < MAX_RETRIES:
        try:
            # 1. 获取专利信息（使用本地IP，不传代理参数）
            res = patent_stil.getGooglePatentInfo(
                patent_clean, 
                language="auto"
            ) 

            if res is None:
                raise ValueError("GooglePatentInfo returned None")

            # 2. 下载 PDF
            # 使用专利号作为文件名，避免title中有特殊字符
            safe_title = "".join(c for c in res.title if c.isalnum() or c in (' ', '-', '_')).strip()
            if not safe_title:
                safe_title = patent_clean
            pdf_save_path = os.path.join(pdf_dir, f"{safe_title}.pdf")
            
            patent_stil.downloadGooglePdf(res.pdf_url, save_path=pdf_save_path)

            # 3. 保存专利信息到CSV
            save_patent_info_to_csv(cid, res, pdf_save_path)

            # 4. 记录成功下载的专利
            save_success_patent(cid, patent_number)

            print(f"[成功] CID:{cid} - {patent_clean} -> {pdf_save_path}")
            success = True
            break  # 跳出重试循环

        except Exception as e:
            print(f"[失败] CID:{cid} - {patent_clean} 第 {current_retry+1} 次重试失败: {e}")
            current_retry += 1
            time.sleep(random.uniform(1, 3))

    if not success:
        print(f"[最终失败] CID:{cid} - 放弃下载: {patent_clean}")
        # 保存失败的专利到JSON文件
        save_failed_patent(cid, patent_number)
    
    return success


def load_patent_numbers_from_cid(cid_folder_path, cid):
    """
    从cid文件夹中读取select_patent.json，提取publication_number列表
    """
    json_path = os.path.join(cid_folder_path, "select_patent.json")
    
    if not os.path.exists(json_path):
        print(f"{cid}未解析")
        return []
    
    try:
        with open(json_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        results = data.get('results', [])
        patent_numbers = []
        
        for item in results:
            pub_num = item.get('publication_number')
            if pub_num:
                patent_numbers.append(pub_num)
        
        print(f"[CID:{cid}] 找到 {len(patent_numbers)} 个专利号")
        return patent_numbers
        
    except Exception as e:
        print(f"[CID:{cid}] 读取select_patent.json失败: {e}")
        return []


def main():
    tasks = []

    # 0. 加载已成功下载的专利列表
    print("正在加载已成功下载的专利列表...")
    success_patents_set = load_success_patents()
    print(f"已成功下载 {len(success_patents_set)} 个专利")

    # 1. 遍历INPUT_DIR下的所有文件夹（cid）
    print(f"正在扫描目录: {INPUT_DIR}")
    
    if not os.path.exists(INPUT_DIR):
        print(f"输入目录不存在: {INPUT_DIR}")
        return
    
    cid_folders = []
    for item in os.listdir(INPUT_DIR):
        item_path = os.path.join(INPUT_DIR, item)
        if os.path.isdir(item_path):
            cid_folders.append((item, item_path))
    
    print(f"找到 {len(cid_folders)} 个CID文件夹")
    
    # 2. 遍历每个cid文件夹，收集任务
    skipped_count = 0
    for cid, cid_path in cid_folders:
        patent_numbers = load_patent_numbers_from_cid(cid_path, cid)
        
        if not patent_numbers:
            continue
        
        # 为每个cid创建输出目录
        pdf_dir = os.path.join(OUTPUT_DIR, cid)
        os.makedirs(pdf_dir, exist_ok=True)
        
        for patent_num in patent_numbers:
            # 检查是否已成功下载过（在收集任务阶段也检查一次，减少任务数量）
            if (str(cid), patent_num) in success_patents_set:
                skipped_count += 1
                continue
            # 任务参数: (专利号, cid, pdf保存目录, 成功专利集合)
            tasks.append((patent_num, cid, pdf_dir, success_patents_set))

    if skipped_count > 0:
        print(f"已跳过 {skipped_count} 个已成功下载的专利")

    if not tasks:
        print("没有找到需要下载的专利任务")
        return

    print(f"共发现 {len(tasks)} 个待下载任务。启动 {PROCESS_NUM} 个进程...")

    # 3. 启动进程池处理任务
    with Pool(processes=PROCESS_NUM) as pool:
        results = pool.map(process_one_patent, tasks)
    
    # 统计结果
    success_count = sum(1 for r in results if r)
    fail_count = len(results) - success_count
    print(f"\n===== 下载完成 =====")
    print(f"成功: {success_count} 个")
    print(f"失败: {fail_count} 个")
    print(f"总计: {len(results)} 个")


if __name__ == "__main__":
    main()
