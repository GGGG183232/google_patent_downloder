import os
import subprocess
import glob
from concurrent.futures import ProcessPoolExecutor, as_completed
from tqdm import tqdm

# ================= 配置区域 =================

MINERU_PATH = "/opt/anaconda3/envs/mineru/bin/mineru"
VLLM_URL = "http://127.0.0.1:30000"

# 建议根据机器核心数调整。MinerU很吃资源，建议设置为 CPU核心数/2 或更少。
# 如果是完全依赖远程 VLLM，本地只做解析，可以设为 10-20，绝对不要设为 200。
MAX_WORKERS = 32

INPUT_ROOT = "/data/pubchem_patent/raw_patent/patent_data"
OUTPUT_ROOT = "/data/pubchem_patent/complete_patent"
# 用逗号分隔字符串即可
TARGET_KEYWORD = "C07Coutput-C07C-part7,output-C07C-part8,output-C07C-part9,output-C07C-part10,output-C07C-part11,output-C07C-part12"

# ===========================================

def _normalize_target_keywords(target_keyword):
    if target_keyword is None:
        return []
    if isinstance(target_keyword, (list, tuple, set)):
        keywords = list(target_keyword)
    else:
        keywords = str(target_keyword).split(",")
    return [k.strip() for k in keywords if str(k).strip()]

def _match_any_keyword(name: str, keywords) -> bool:
    return any(k in name for k in keywords)

def get_target_directories():
    """
    修复后的逻辑：只返回需要处理的文件夹路径，不要根据文件数量重复添加。
    """
    if not os.path.exists(INPUT_ROOT):
        print(f"❌ 错误: 输入根目录不存在 -> {INPUT_ROOT}")
        return []

    target_dirs = []
    keywords = _normalize_target_keywords(TARGET_KEYWORD)
    print(f"🔍 正在扫描 {INPUT_ROOT} 下包含任意关键词 {keywords} 的文件夹...")

    for item in os.listdir(INPUT_ROOT):
        input_sub_path = os.path.join(INPUT_ROOT, item)
        
        # 必须是文件夹 且 名称包含关键词
        if os.path.isdir(input_sub_path) and _match_any_keyword(item, keywords):
            output_sub_path = os.path.join(OUTPUT_ROOT, item)
            
            # 简单检查一下该目录下有没有PDF，有才加入任务
            has_pdf = any(f.lower().endswith('.pdf') for f in os.listdir(input_sub_path))
            
            if has_pdf:
                # 【重要修复】这里只添加一次目录对，不要套在 pdf_files 的循环里！
                target_dirs.append((input_sub_path, output_sub_path))
                print(f"   📂 命中目录: {item}")
            else:
                # print(f"   ⚠️ 跳过: {item} (无PDF)")
                pass

    return target_dirs

def check_environment():
    if not os.path.isfile(MINERU_PATH):
        print(f"❌ 错误: 找不到 mineru -> {MINERU_PATH}")
        return False
    if not os.path.exists(OUTPUT_ROOT):
        os.makedirs(OUTPUT_ROOT, exist_ok=True)
    return True

def process_single_file(args):
    filename, input_cat_dir, output_cat_dir = args
    
    input_path = os.path.join(input_cat_dir, filename)
    file_name_no_ext = os.path.splitext(filename)[0]
    
    # 确保父级输出目录存在
    os.makedirs(output_cat_dir, exist_ok=True)

    # 构造命令
    # 注意：mineru 命令如果有报错，stderr 会捕获
    cmd = (
        f"'{MINERU_PATH}' "
        f"-p '{input_path}' "
        f"-o '{output_cat_dir}' "
        f"-b vlm-http-client "
        f"-u {VLLM_URL}"
    )

    try:
        # 使用 subprocess.run 执行
        # capture_output=True 可以同时捕获 stdout 和 stderr
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        
        if result.returncode != 0:
            # 如果 mineru 返回非0状态码，抛出错误
            raise Exception(f"MinerU Exited with {result.returncode}. Stderr: {result.stderr.strip()}")

        # 检查是否真的生成了结果文件夹
        expected_output_folder = os.path.join(output_cat_dir, file_name_no_ext)
        if not os.path.exists(expected_output_folder):
             raise Exception("MinerU finished but output folder not found (Silent Failure)")

        return (True, f" 成功: {file_name_no_ext}")
        
    except Exception as e:
        return (False, f" 失败: {filename} | 错误: {str(e)[:200]}") # 截断错误信息防止刷屏

def main():
    if not check_environment():
        return
        
    target_dirs = get_target_directories()
    
    if not target_dirs:
        print(f"⚠️ 未找到任务目录")
        return

    print(f" 开始处理 | 目录数: {len(target_dirs)} | 并发数: {MAX_WORKERS}")
    print("-" * 50)

    # 全局统计
    global_success = 0
    global_fail = 0

    # 遍历每个目录
    for input_dir, output_dir in target_dirs:
        folder_name = os.path.basename(input_dir)
        
        # 获取该目录下的所有 PDF
        all_files = [f for f in os.listdir(input_dir) if f.lower().endswith('.pdf')]
        total_files = len(all_files)
        
        if total_files == 0:
            continue

        print(f" 正在处理目录: {folder_name} (文件数: {total_files})")

        # 准备任务参数
        tasks_args = []
        for f in all_files:
            tasks_args.append((f, input_dir, output_dir))
            
        success_count = 0
        fail_count = 0
        
        # 启动进程池
        with ProcessPoolExecutor(max_workers=MAX_WORKERS) as executor:
            # 提交当前目录下的所有文件任务
            futures = [executor.submit(process_single_file, arg) for arg in tasks_args]
            
            # 进度条
            pbar = tqdm(as_completed(futures), total=total_files, desc=f"Progress", ncols=100)
            
            for future in pbar:
                success, message = future.result()
                if success:
                    success_count += 1
                else:
                    fail_count += 1
                    # 只有失败时才打印详细信息到控制台，避免成功信息刷屏
                    pbar.write(message)
                
                pbar.set_postfix({"OK": success_count, "Err": fail_count})

        print(f" 目录完成: {folder_name} | 成功: {success_count} | 失败: {fail_count}\n")
        global_success += success_count
        global_fail += fail_count

    print(f"🎉 全部完成。总成功: {global_success}, 总失败: {global_fail}")

if __name__ == "__main__":
    main()