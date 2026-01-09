# PubChem & Google Patents 药物专利数据采集与处理工具集

本项目是一套完整的药物化合物数据采集与专利分析工具，用于从 PubChem 获取化合物信息，并在 Google Patents 上检索相关合成专利，最终下载并解析专利 PDF 文档。

---

## 📁 项目结构

```
20251228pubchemspider/
├── 1pubchem/
│   └── pubchem_downloder.py      # PubChem 化合物数据爬虫
├── 2googlepatentjson/
│   └── googlePatent_multiprocess_v2.2.py  # Google Patents 专利检索爬虫
├── 3selectpatent/
│   └── 2selectpatent_手册_demo.py # 专利筛选脚本
├── 4downloder/
│   └── patent_downloder.py       # 专利 PDF 下载器
├── 5mineru/
│   └── mineruA.py                # PDF 文档解析工具
└── 111/                          # 示例数据目录
    └── [CID]/
        ├── patents_results.json
        └── select_patent.json
```

---

## 🔧 工具说明

### 1️⃣ PubChem 化合物爬虫 (`1pubchem/pubchem_downloder.py`)

**功能**: 从 PubChem 数据库批量爬取化合物信息

**特性**:
- 多进程并发爬取，支持 Clash Load Balance 代理模式
- 从指定 CID 开始无限爬取
- 自动保存爬取进度，支持断点续爬
- 随机 User-Agent 池，降低被封风险
- 失败 CID 自动记录

**配置项**:
| 参数 | 默认值 | 说明 |
|------|--------|------|
| `START_CID` | 146467 | 起始化合物 CID |
| `MAX_WORKERS` | 10 | 并发进程数 |
| `CLASH_PROXY` | 127.0.0.1:7890 | Clash 代理地址 |
| `REQUEST_INTERVAL` | 5-10秒 | 请求间隔 |

**使用方法**:
```bash
# 基本运行
python pubchem_downloder.py

# 指定参数
python pubchem_downloder.py --workers 5 --start 150000 --end 200000

# 从上次进度继续
python pubchem_downloder.py --resume

# 不使用代理
python pubchem_downloder.py --no-proxy
```

---

### 2️⃣ Google Patents 专利检索爬虫 (`2googlepatentjson/googlePatent_multiprocess_v2.2.py`)

**功能**: 在 Google Patents 上检索药物合成相关专利

**特性**:
- 基于 SeleniumBase 的自动化爬虫，支持绕过反爬机制
- 构建药物名称 + 合成关键词的布尔查询
- 多进程并发 + Clash 负载均衡代理
- 支持失败 CID 重爬模式
- 指数退避重试策略（120s → 240s → 480s）

**合成关键词**:
```python
["synthesis", "preparation", "making", "合成", "Process"]
```

**配置项**:
| 参数 | 默认值 | 说明 |
|------|--------|------|
| `MAX_WORKERS` | 5 | 并发进程数 |
| `REQUEST_INTERVAL` | 60-90秒 | 请求间隔（防封） |
| `MAX_RETRIES` | 3 | 最大重试次数 |

**使用方法**:
```bash
python googlePatent_multiprocess_v2.2.py --workers 3 --start 0 --end 100
```

---

### 3️⃣ 专利筛选脚本 (`3selectpatent/2selectpatent_手册_demo.py`)

**功能**: 从爬取的专利结果中筛选出与合成路线相关的专利

**筛选逻辑**:
- ✅ **包含关键词**: 路线、合成、中间体、制备、Synthesis、Intermediate、Process 等
- ❌ **排除关键词**: 
  - 设备类: 设备、器械、装置、apparatus、device
  - 生物制剂: 多肽、蛋白、抗体、疫苗、peptide、protein
  - 生药类: 提取物、药材、中药、extract、herbal
  - 检测类: 检测、诊断、detection、diagnosis

**输入/输出**:
- 输入: `patents_results.json` (每个 CID 文件夹下)
- 输出: `select_patent.json` (筛选后的专利)

**使用方法**:
```bash
python 2selectpatent_手册_demo.py
```
> ⚠️ 运行前需修改脚本中的 `main_drug_folder` 路径

---

### 4️⃣ 专利 PDF 下载器 (`4downloder/patent_downloder.py`)

**功能**: 批量下载 Google Patents 的 PDF 全文

**特性**:
- 依赖 `patent_stil` 自定义包获取专利详情
- 多进程并行下载
- 专利信息保存到 CSV 文件
- 支持断点续传（记录成功/失败的专利）
- 文件锁保证多进程写入安全

**保存的专利信息**:
- 专利公开号、标题、摘要
- 发明人、申请号、公开日期
- 权利要求、详细描述
- 引用信息、法律事件等

**配置项**:
| 参数 | 默认值 | 说明 |
|------|--------|------|
| `PROCESS_NUM` | 10 | 并发进程数 |
| `MAX_RETRIES` | 3 | 最大重试次数 |

**使用方法**:
```bash
python patent_downloder.py
```

---

### 5️⃣ PDF 解析工具 (`5mineru/mineruA.py`)

**功能**: 使用 MinerU 工具解析专利 PDF 文档

**特性**:
- 调用 MinerU 进行 PDF 内容提取
- 支持远程 VLLM 服务进行文档理解
- 多进程并行处理
- 按关键词匹配目标文件夹
- 带进度条显示

**配置项**:
| 参数 | 默认值 | 说明 |
|------|--------|------|
| `MINERU_PATH` | /opt/anaconda3/envs/mineru/bin/mineru | MinerU 可执行文件路径 |
| `VLLM_URL` | http://127.0.0.1:30000 | VLLM 服务地址 |
| `MAX_WORKERS` | 32 | 并发进程数 |
| `TARGET_KEYWORD` | C07C... | 目标文件夹关键词 |

**使用方法**:
```bash
python mineruA.py
```

---

## 📋 依赖环境

### Python 版本
- Python 3.8+

### 依赖包
```bash
pip install requests selenium seleniumbase filelock tqdm
```

### 其他依赖
- **Clash**: 代理工具，需配置 Load Balance 模式
- **patent_stil**: 自定义专利下载包（需单独安装）
- **MinerU**: PDF 解析工具（需安装 conda 环境）

---

## 🚀 完整工作流程

```
┌─────────────────────────────────────────────────────────────────┐
│  1. PubChem 爬虫                                                 │
│     pubchem_downloder.py                                        │
│     → 获取化合物 CID、名称等基本信息                              │
└─────────────────────┬───────────────────────────────────────────┘
                      ↓
┌─────────────────────────────────────────────────────────────────┐
│  2. Google Patents 爬虫                                          │
│     googlePatent_multiprocess_v2.2.py                           │
│     → 检索每个化合物的合成专利                                    │
└─────────────────────┬───────────────────────────────────────────┘
                      ↓
┌─────────────────────────────────────────────────────────────────┐
│  3. 专利筛选                                                     │
│     2selectpatent_手册_demo.py                                   │
│     → 过滤掉无关专利，保留合成路线相关专利                         │
└─────────────────────┬───────────────────────────────────────────┘
                      ↓
┌─────────────────────────────────────────────────────────────────┐
│  4. PDF 下载                                                     │
│     patent_downloder.py                                         │
│     → 下载筛选后专利的 PDF 全文                                   │
└─────────────────────┬───────────────────────────────────────────┘
                      ↓
┌─────────────────────────────────────────────────────────────────┐
│  5. PDF 解析                                                     │
│     mineruA.py                                                  │
│     → 解析 PDF 内容，提取结构化数据                               │
└─────────────────────────────────────────────────────────────────┘
```

---

## ⚠️ 注意事项

1. **代理配置**: 爬虫脚本依赖 Clash 代理，请确保 Clash 运行在 `127.0.0.1:7890`
2. **请求频率**: 为避免被封禁，请勿过度提高并发数或降低请求间隔
3. **路径配置**: 脚本中的输入/输出路径为 Linux 格式，Windows 用户需修改为本地路径
4. **断点续爬**: 所有爬虫都支持断点续爬，中断后重新运行即可继续

---

## 📄 数据格式

### patents_results.json
```json
{
  "pubchem_cid": 12345,
  "drug_name": "Aspirin",
  "query": "\"Aspirin\" AND (\"synthesis\" OR \"preparation\")",
  "results_count": 50,
  "results": [
    {
      "publication_number": "US-1234567-A",
      "title": "Process for synthesis of aspirin",
      "pdf": "https://..."
    }
  ]
}
```

### select_patent.json
```json
{
  "pubchem_cid": 12345,
  "drug_name": "Aspirin",
  "original_results_count": 50,
  "selected_results_count": 15,
  "results": [...]
}
```

---

## 📝 License

本项目仅供学习研究使用，请遵守相关网站的服务条款。

---

## 👨‍💻 作者

Created on 2025-12-28

