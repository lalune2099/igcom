# IGCom 数据抓取与变化率表格自动化

这个仓库用于在服务器定时抓取 IG 金融市场数据，更新变化率 Excel 模板，并按需通过 Gmail 发送结果附件。

## 统一 CFD 日报与断点恢复（2026-12-12）

凌晨抓取只保留 `all.py`。部署前先备份服务器 `/igcom/.env` 和手工改过的旧脚本，核对服务器账号编号。请在非运行时段暂停旧任务、更新代码和云助手命令，核对每个需要保留的时段后再启用。旧脚本里的账号常量不再生效。代码更新不迁移密钥，也不改变云助手运行时间。

1. 在服务器 `/igcom/.env` 里用 `IG_PROFILES=ACCOUNT2,ACCOUNT1` 指定允许使用的账号和顺序（仅为格式示例）。不要照搬其他机器的编号。只使用有权限的 LIVE 账号。`IG_PROFILE` 优先级更高，设置后只用该账号。两者均未设置时按编号读取未注释的配置。可通过环境变量 `IG_ENV_FILE` 指定另一份配置。
2. 先运行 `python3 -m unittest discover -s checks -v` 做离线检查；`python3 all.py --no-email` 才会实际消耗 IG 额度并输出报表。需要隔离试跑归档时，另加 `--output-root-dir /igcom/verification/outputs`，不要放到生产 `outputs` 下面。
3. `python3 all.py --status` 只读 `outputs/state/ig.sqlite3`，显示北京时间的近期任务、账号最近一次额度快照、错误及邮件记录，不登录 IG。`smtp_accepted` 不代表已送达收件箱；`sending` 和 `failed_or_unconfirmed` 需核查后再决定是否补发。
4. 同一北京时间分钟视为同一任务。例：`python3 all.py --at '2026-12-12 05:05'` 从该分钟的断点继续，始终不发邮件。不同分钟是新任务。同一任务已尝试邮件就不自动重发。不要删除 `outputs/state`，备份时应同时保存数据库和原 Excel 归档。

数据库仅从新版首次运行起保存 CFD 报价，按任务、EPIC、周期、UTC 时间保留买卖价及原始返回；旧 Excel 不导入数据库，白天的历史累计仍读取新旧归档。每个品种的每个周期独立提交，34 项请求完成后才发布整份归档。空行情不等于请求失败，可能是休市；全部为空时停止。账户需补资料或被停用时记录暂停原因，解决后需人工解除该账号的暂停。额度用尽按 API 倒计时暂停，未取得重置时间则一小时后复查。账号级故障可切至下一个许可账号；网络故障只有限重试读取操作，公共限流停止任务，不轮换。

## 累计邮件上传超时修复（2026-10-31）

服务器实测累计邮件在 SMTP `DATA` 上传阶段发生 `socket.timeout: The write operation timed out`，原来的30秒超时被 Python 包装为 `Server not connected`。连接、TLS、登录和附件大小检查均已通过。

- `monthly_report.py` 的共用邮件函数默认超时从30秒调整为180秒，支持通过函数参数 `smtp_timeout` 覆盖；这是套接字操作超时，不是整封邮件的总时长上限。
- 邮件内容在连接前完成编码，日志记录连接、TLS、登录、发送阶段及完整异常堆栈，便于区分上传超时与其他故障。
- 邮件已被 SMTP 接受后，退出连接失败只记录警告，不再误报为发送失败。部分收件人被拒绝时明确报告未全部发送成功。
- 不自动重发，避免服务器已接受邮件但确认丢失时重复发送。未改变累计表生成、附件、收件人或凌晨脚本。

本次验证包括5项离线传输回归及服务器实发：临时测试采用180秒超时，`DATA` 上传耗时54.6秒并返回250，3个收件人均未被拒绝，退出连接正常。这确认延长超时解决了本次上传失败；SMTP 接受不代表收件箱最终送达。若后续180秒仍超时，应继续排查服务器到 Gmail 的上传线路。

## 目录分层与历史累计（2026-10-27）

新运行按北京时间的运行月份保存，Excel 内部仍使用伦敦时间：

```text
/igcom/outputs/
├── data/
│   ├── 202604/
│   │   └── historical_data_20260430_040513/
│   └── 202610/
│       ├── historical_data_20261027_020503/
│       ├── historical_data_20261027_030503/
│       └── historical_data_20261027_040503/
└── monthly_reports/
    ├── IG变化率_历史累计_公式版.xlsx
    └── IG变化率_历史累计_详细版.xlsx
```

- 凌晨任务统一使用 `all.py`，邮件附件名保持原样；账号选择规则见顶部。
- `backfill_daily.py` 复用主脚本，按模拟的北京时间写入对应月份，仍禁止发送邮件。
- 累计报表同时兼容旧的 `outputs/historical_data_*` 和新的 `outputs/data/YYYYMM/historical_data_*`。
- 汇总同时读取新旧位置，按目录名的运行时间排序。同一记录采用较晚运行的有效数字，空值、非数字和无穷值不覆盖已有有效价格。旧文件若没有运行目录名，仍以文件修改时间排序。
- 不会自动移动、删除服务器的已有目录，也不会根据缺失日期调用 API 补数据。旧月报保留。

白天的云助手任务可以继续执行相同入口，默认生成全部已有日期的历史累计表，一封邮件发送两个附件：

```bash
python3 /igcom/combined_monthly_reports.py
```

只生成、不发邮件的检查命令：

```bash
python3 /igcom/combined_monthly_reports.py --no-email
```

仍可明确指定某个月，生成原来的月报文件：

```bash
python3 /igcom/combined_monthly_reports.py --report-month 202610 --no-email
```

默认读取 `/igcom/outputs/`，输出到 `/igcom/outputs/monthly_reports/`；可用 `--output-root-dir` 和 `--report-dir` 覆盖路径。公式版读取每日变化率表，详细版读取原始表的 `30Min`，所以两份累计表的起止日期取决于各自保留的源文件，可能不同。详细版不会仅因为文件名日期而新增一个没有原始记录的日期。

### 首次建立，之后增量更新

- 第一次读取所有保留的归档，建立两份历史累计表。以后打开同名累计表，只解析新增或发生变化的源文件；通过路径、文件大小和修改时间识别变化。
- 新日期追加在后面；已有日期在原位置更新，不重复增加行。补入更早的日期时按日期插入，并重新生成受影响行的公式，保持跨日、跨月引用正确。
- 每个价格记录保留来源优先级，较早运行的归档不能覆盖较新的有效价格；新空值也不清除已有有效值。已经累计的数据不会因为某个源文件被移走而自动删除。
- 没有源文件变化时，直接复用现有累计表，不重新解析历史 Excel，也不重新保存累计文件；开启邮件时仍发送这一对附件。
- 保存到临时文件成功后才替换累计表。Excel 的 `.xlsx` 是压缩文件，保存时仍需写出整个工作簿；“增量”指不再每天解析全部历史归档、重建全部数据行，并非只往文件末尾写几个字节。

每份累计表旁会自动生成同名的 `.xlsx.state.json.gz` 处理记录，保存已处理文件及价格来源，不含账号或密码，也不会作为邮件附件。备份或迁移累计表时请一起保留该文件。累计表没有匹配的处理记录（例如旧版首次升级、处理记录丢失、表格被其他程序修改）时，会从现存源归档重新建立，因此原始归档应继续保留。

需要根据现存归档重新核算全部累计数据时，可明确执行：

```bash
python3 /igcom/combined_monthly_reports.py --rebuild --no-email
```

`--rebuild` 也会重新读取模板；普通增量更新沿用累计表原有的布局。指定 `--report-month YYYYMM` 时仍按原逻辑重新生成单月报表，不使用历史累计的处理记录。以上命令只读取本地文件，不调用 IG API；是否发送邮件由邮件参数决定。

单独运行 `monthly_report.py` 或 `detailed_monthly_report.py` 仍默认生成当前月。若要发送两份历史累计表，请运行 `combined_monthly_reports.py`。本次不修正旧价格的报价单位、不补齐历史空缺，也不调整冬令时定时安排。

两份历史累计表均保留全部数据与公式，默认只显示各自累计数据中最新的两个日期，较早日期的行自动隐藏。公式版的8个业务工作表和详细版的48个半小时工作表均适用；前两行表头固定显示。这里指最新两个已有日期，不是按电脑日期倒推48小时；不足两天则全部显示。每次更新会调整隐藏范围，隐藏行仍参与公式计算，可在 Excel/WPS 中取消隐藏查看。明确指定 `--report-month` 的月报保留原来的显示方式。

凌晨任务继续发送主脚本生成的每日变化率表（当日与前一交易日的对比）；白天任务运行 `combined_monthly_reports.py`，一封邮件发送截至目前的历史累计公式版和详细版。两条流程不互相替代。

## 本次更新（2026-10-22）

- 修复请求时区：根据登录会话的账号时区转换请求范围，返回数据统一使用伦敦时间。
- 修复增量覆盖：按“时间＋EPIC＋Resolution”去重，有效新数据优先覆盖旧数据，无效新值不覆盖有效旧值。
- 明确变化率表取数：05、07、15、19、20使用1h；18:00与18:30使用30Min并交换源时间。
- 修复月度详细版混用周期的问题：只读取30Min记录，保留原始时间，不交换18:00与18:30。
- 增加合并前原始价格、请求状态及新旧价格对照，缺少指定源数据时留空并警告。
- 验证通过：12项离线测试；使用已保存的API原始数据完成96次解析检查、384个日表单元格检查和12个详细表记录检查。上述离线验证不调用API或发送邮件。
- 本次不处理SPREADBET与CFD账号的报价单位差异、KO产品扩展、冬令时定时安排，也不自动修正历史归档表格。

代码主体沿用原脚本的流程：

1. 从 IG API 抓取全量历史数据，包括 `1h` 和 `30Min` 两种粒度。
2. 数据索引统一转换为伦敦时间，并标注 `Resolution`。
3. 更新模板中的日期 sheet，包括 `05/07/15/20时` 和 `05/07/15/20变化率`。
4. 从全量数据中筛选模板需要的时间点：
   - `1h`：`05`、`07`、`15`、`19`、`20`
   - `30Min`：`18:00`、`18:30`
5. 将筛选后的 `Close` 写入模板。
6. 默认通过 Gmail 发送最终 Excel 附件，`--at` 和 `--no-email` 不发送。

## 主要运行脚本

`all.py` 是凌晨抓取唯一入口。周一按伦敦日期自动识别，无须另设脚本。

## 数据周期与增量更新

所有报表时间均为伦敦时间，Close 为买卖价平均值，买价或卖价缺失时不计算有效 Close。

| 报表 | 使用的记录 |
| --- | --- |
| 每日变化率表、月度公式版 | 05、07、15、19、20 使用 `1h`；表格18:00读取原始 `30Min` 的18:30，表格18:30读取原始 `30Min` 的18:00 |
| 月度详细版 | 所有时间只使用 `30Min`，按原始伦敦时间填写，不交换18:00和18:30 |

`all.py` 在登录后读取会话的 `timezoneOffset`，将北京时间的抓取范围转换成账号对应的 API 请求时间。返回记录优先按 `snapshotTimeUTC` 转为伦敦时间；没有 UTC 字段时才使用账号时区解释 `snapshotTime`。如果登录结果没有有效的时区偏移，则跳过该账号，避免猜测时间。

首次抓取最近两天（伦敦周一取四天）。数据库有可复用的已完成窗口时，抓取上次结束前一小时至今，至少刷新最近三小时，最多覆盖本次窗口。合并按“UTC 时间＋EPIC＋Resolution”去重，保留最新有效值。

小时线在收盘前可能继续变化，后续运行会用本次有效记录覆盖之前的值。代码不会因为写入过一次就锁定价格。

每次运行保存在 `outputs/data/YYYYMM/historical_data_YYYYMMDD_HHMMSS/`，原有 CSV、Excel 文件名和邮件附件保持原样，额外保存：

| 新增文件 | 用途 |
| --- | --- |
| `api_raw/request_metadata.json` | CFD 标记和 UTC 请求边界，各请求的账号编号和偏移见 fetch_status.json |
| `api_raw/<EPIC>_1h.json`、`api_raw/<EPIC>_30Min.json` | 当次 API 返回的原始价格列表，合并前保留；请求失败、未返回价格时可能没有该文件 |
| `api_raw/fetch_status.json` | 每个品种、周期的成功、空数据、部分无效或失败状态 |
| `Fetched_Products_1h_30min.csv` | 仅本次抓取到的有效数据，不含上次运行的数据 |
| `Merge_price_audit.csv` | 增量运行的新旧价格对照，标记新增、刷新、历史沿用和请求范围内未刷新 |

发生未恢复的请求异常时停止，不发送半成品。正常返回但缺少所需周期或交换后的源时间时，对应单元格留空，不改用其他周期或相邻时间。

这些修复不自动修正已经归档的旧价格。月度详细版可由已有原始表重新生成，但旧原始表中未成功刷新的价格仍需要独立核查。定时任务的执行时间不由这些修复调整。

`ACC_TYPE=LIVE` 仅指定正式环境。新版在请求前确认 CFD 身份，必要时临时切换，不改变默认子账户，不按固定倍数换算旧 Spread Bet 价格。

## 目录与文件

| 文件 | 说明 |
| --- | --- |
| `config.py` | 统一读取 IG 账号、API key、Gmail 授权码和收件人 |
| `.env.example` | 环境变量模板，不包含真实密钥 |
| `.gitignore` | 忽略 `.env`、`apikey.txt`、缓存和运行输出 |
| `IG变化率表格(英区).xlsx` | 原始 Excel 模板 |
| `all.py` | 凌晨抓取和发送日表的唯一入口 |
| `legacy_us500_check.py` | 旧版 US500 单品种手动检查，不用于定时抓取 |
| `combine.py`、`for1day.py`、`live.py`、`onlyfor3.py`、`send.py`、`test.py` | 备用或历史辅助脚本，已改为从 `config.py` 读取配置 |
| `cumulative_runs.py` | 共用的请求时区转换、原始价格留存及增量合并 |
| `report_sources.py` | 汇总源文件排序、有效价格检查、累计处理记录与安全保存 |
| `monthly_report.py` | 累积每日变化率表，生成月度公式版 |
| `detailed_monthly_report.py` | 从原始数据的30Min记录生成月度详细版 |
| `combined_monthly_reports.py` | 默认生成两份历史累计表并在同一邮件中发送，可指定月份 |

运行时会生成这些文件或目录，不需要提交到 GitHub：

| 运行输出 | 说明 |
| --- | --- |
| `outputs/data/YYYYMM/historical_data_*/` | 每次运行的归档目录，保存抓取数据和结果表 |
| `outputs/data/YYYYMM/historical_data_*/IG变化率_模版更新_YYYYMMDD.xlsx` | 日期更新后的模板 |
| `outputs/data/YYYYMM/historical_data_*/IG变化率_YYYYMMDD.xlsx` | 最终填好数据的结果表 |
| `__pycache__/` | Python 缓存 |

## 配置方式

真实账号、API key、Gmail 授权码不要写进代码，也不要上传 GitHub。服务器上需要在 `/igcom/.env` 放置配置文件。

可以先复制模板：

```bash
cd /igcom
cp .env.example .env
```

然后编辑 `.env`：

```bash
nano /igcom/.env
```

`.env` 需要填写这些字段：

```env
IG_ACCOUNT1_USERNAME=
IG_ACCOUNT1_PASSWORD=
IG_ACCOUNT1_API_KEY=
IG_ACCOUNT1_ACC_TYPE=LIVE

IG_ACCOUNT2_USERNAME=
IG_ACCOUNT2_PASSWORD=
IG_ACCOUNT2_API_KEY=
IG_ACCOUNT2_ACC_TYPE=LIVE

IG_ACCOUNT3_USERNAME=
IG_ACCOUNT3_PASSWORD=
IG_ACCOUNT3_API_KEY=
IG_ACCOUNT3_ACC_TYPE=LIVE

IG_ACCOUNT4_USERNAME=
IG_ACCOUNT4_PASSWORD=
IG_ACCOUNT4_API_KEY=
IG_ACCOUNT4_ACC_TYPE=LIVE

GMAIL_USER=
GMAIL_APP_PASSWORD=
GMAIL_RECIPIENTS=
GMAIL_SERVER=smtp.gmail.com
GMAIL_PORT=587
```

`GMAIL_RECIPIENTS` 支持多个收件人，用英文逗号或分号分隔：

```env
GMAIL_RECIPIENTS=user1@example.com,user2@example.com,user3@example.com
```

使用账号池时不要设置 `IG_PROFILE`。调试时可锁定单一账号：

```env
IG_PROFILE=ACCOUNT1
```

## 服务器更新代码

如果服务器 `/igcom` 已经是这个 Git 仓库：

```bash
cd /igcom
git pull origin main
```

如果服务器 `/igcom` 不是 Git 仓库，可以先克隆到临时目录，再同步到 `/igcom`，注意保留服务器上的 `.env`：

```bash
cd /tmp
rm -rf igcom_new
git clone <你的 GitHub 仓库地址> igcom_new
rsync -av --exclude='.git' --exclude='.env' --exclude='apikey.txt' /tmp/igcom_new/ /igcom/
```

第一次部署时，把本地已填好的 `.env` 上传到服务器：

```bash
scp D:\Desktop\igg\igcom\.env root@服务器IP:/igcom/.env
```

如果已经在服务器手工创建过 `/igcom/.env`，后续更新代码时不要覆盖它。

## 定时任务命令

凌晨各时段均使用同一条命令。相同命令在不同时段执行并不重复，不要误删需要的运行时间。

```bash
python3 /igcom/all.py
```

白天累计报表仍单独运行：

```bash
python3 /igcom/combined_monthly_reports.py
```

建议定时任务继续使用 `Asia/Shanghai` 时区，统一读取 `/igcom/.env`。

## 手动运行与检查

服务器上可以先做语法检查：

```bash
cd /igcom
python3 -m py_compile config.py cumulative_runs.py all.py ig_cfd.py ig_store.py scheduled_history.py backfill_daily.py combined_monthly_reports.py detailed_monthly_report.py
```

确认 `.env` 配置可以正常读取：

```bash
cd /igcom
python3 -c "import config; print(config.get_ig_account('ACCOUNT1').acc_type); print(len(config.get_gmail_config().receive_usr_list))"
```

手动运行某个脚本：

```bash
cd /igcom
python3 all.py
```

## 依赖

脚本主要依赖：

- `trading_ig`
- `pandas`
- `openpyxl`
- `pytz`
- `tenacity`

如果服务器缺少依赖，可以安装：

```bash
pip3 install requests trading-ig pandas openpyxl pytz tenacity
```

## 安全注意事项

- `.env` 不要提交到 GitHub。
- `apikey.txt` 不要提交到 GitHub。
- Gmail 需要使用应用专用授权码，不要使用邮箱登录密码。
- 如果账号、API key 或 Gmail 授权码曾经上传到公开仓库，建议重新生成或作废旧密钥。
- 代码现在通过 `config.py` 读取配置，缺少字段时会直接报出缺失的环境变量名，方便定位问题。
