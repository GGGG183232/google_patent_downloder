"""
    遍历 'drug' 文件夹 (input_dir)，查找每个子文件夹下的 JSON 文件。
    读取 JSON 中的 "results" 里的 "title"，
    利用正则化筛选出与合成路线相关的专利，
    然后在文件夹下输出 select_patent.json。

    预期的目录结构:
    111/
    ├── 6/
    │   └── patents_results.json
    ├── 19/
    │   └── patents_results.json
    └── ...
"""
import json
import os
import re


def select_patents_from_json(input_dir, keywords_route, keywords_exclude):
    """
    遍历 input_dir 中的子文件夹，读取每个子文件夹中的 JSON 文件，
    筛选出与合成路线相关的专利，输出到 select_patent.json
    """
    print(f"开始扫描目录: {input_dir}")
    
    # 遍历 input_dir 中的每一项 (例如 '6', '19' 等)
    for drug_name in os.listdir(input_dir):
        drug_dir = os.path.join(input_dir, drug_name)
        
        # 确保这一项是一个目录
        if not os.path.isdir(drug_dir):
            print(f"跳过 (不是目录): {drug_name}")
            continue
        
        print(f"\n正在处理文件夹: {drug_name} (路径: {drug_dir})")
        
        # 查找该目录下的 JSON 文件
        json_files = [f for f in os.listdir(drug_dir) if f.endswith('.json') and f != 'select_patent.json']
        
        if not json_files:
            print(f"  未找到 JSON 文件，跳过")
            continue
        
        # 处理每个 JSON 文件
        for json_filename in json_files:
            json_path = os.path.join(drug_dir, json_filename)
            print(f"  正在处理 JSON 文件: {json_path}")
            
            try:
                with open(json_path, 'r', encoding='utf-8') as f:
                    data = json.load(f)
            except Exception as e:
                print(f"  读取 JSON 文件出错: {e}")
                continue
            
            # 检查 JSON 结构中是否有 results
            if 'results' not in data or not isinstance(data['results'], list):
                print(f"  JSON 文件中没有 'results' 字段或格式不正确，跳过")
                continue
            
            results = data['results']
            print(f"  共有 {len(results)} 条专利记录")
            
            # 构建正则表达式模式
            regex_pattern_route = '|'.join([re.escape(key) for key in keywords_route])
            regex_pattern_exclude = '|'.join([re.escape(key) for key in keywords_exclude])
            
            # 筛选与合成路线相关的专利
            selected_patents = []
            for patent in results:
                title = patent.get('title', '')
                if not title:
                    continue
                
                # 检查是否包含合成路线关键词
                if re.search(regex_pattern_route, title, re.IGNORECASE):
                    # 检查是否包含排除关键词
                    if not re.search(regex_pattern_exclude, title, re.IGNORECASE):
                        selected_patents.append(patent)
            
            print(f"  筛选出 {len(selected_patents)} 条与合成路线相关的专利")
            
            # 输出 select_patent.json
            if selected_patents:
                output_data = {
                    "pubchem_cid": data.get("pubchem_cid"),
                    "drug_name": data.get("drug_name"),
                    "iupac_name": data.get("iupac_name"),
                    "query": data.get("query"),
                    "original_results_count": data.get("results_count"),
                    "selected_results_count": len(selected_patents),
                    "results": selected_patents
                }
                
                output_path = os.path.join(drug_dir, 'select_patent.json')
                try:
                    with open(output_path, 'w', encoding='utf-8') as f:
                        json.dump(output_data, f, ensure_ascii=False, indent=2)
                    print(f"  已保存到: {output_path}")
                except Exception as e:
                    print(f"  保存 JSON 文件出错: {e}")
            else:
                print(f"  没有筛选到相关专利，未生成 select_patent.json")


# --- 主程序入口 ---
if __name__ == "__main__":
    keywords_route = [
        "路线", "合成", "中间体", "制备", "改进", "新方法", "新工艺",
        "Route", "Synthesis", "Synthesis of", "Intermediate", "preparation", 
        "preparations", "formation", "preparing", "Process"
    ]
    
    # 排除关键词列表 - 用于过滤掉设备、生药、生物制剂相关的专利
    keywords_exclude = [
        # 设备/器械相关
        "设备", "器材", "器械", "装置", "机器", "机械", "仪器", "系统", 
        "apparatus", "device", "equipment", "machine", "instrument",
        
        # 生物制剂/生物药相关
        "多肽", "蛋白质", "蛋白", "疫苗", "氨基酸", "残基", "二硫键", "结构域", "糖基化", 
        "抗体", "抗原", "基因", "细胞", "核酸", "DNA", "RNA", "酶", "发酵", "菌株", "菌", 
        "病毒", "免疫", "靶点", "重组", "克隆", "表达载体", "质粒",
        "peptide", "protein", "vaccine", "amino acid", "antibody", "antigen", "gene", "cell",
        "nucleic acid", "enzyme", "fermentation", "virus", "immune", "recombinant",
        
        # 生药/中药相关
        "提取物", "药材", "草药", "中药", "植物", "天然产物", "萃取", "浸膏", "饮片",
        "extract", "herbal", "plant", "natural product",
        
        # 其他排除
        "检测", "诊断", "测定", "分析方法", "detection", "diagnosis", "assay"
    ]

    main_drug_folder = r"/data/pubchem/google_patent_cjj/111"
    
    if os.path.isdir(main_drug_folder):
        select_patents_from_json(main_drug_folder, keywords_route, keywords_exclude)
    else:
        print(f"目录不存在: {main_drug_folder}")
