# 实验3：UDP socket 文件传输

- 姓名：季秀玲
- 学号：251006128
- 班级：网工25
- 报告：`251006128季秀玲.doc`（9 页，含 8 张运行截图 + 1 张 L3 测试图片）
- 运行环境：Windows 11，Python 3.9.13

> 提交前请把源码顶部注释里的 GitHub 地址占位符
> `https://github.com/你的GitHub用户名/udp-file-transfer-lab`
> 替换成你自己的公有仓库地址。

## 文件说明

| 文件 | 作用 |
|---|---|
| `channel.py` | 课程提供的不可靠信道模拟器，`seed=251006128` |
| `echo.py` | T0 自检用回声服务器 |
| `test_client.py` | T0 自检客户端 |
| `l1_client.py` | T2/L1 无确认发送端 |
| `l1_server.py` | T2/L1 无确认接收端 |
| `udpclient.py` | 最终 L2 客户端，支持 TXT、二进制、目录自动打包 |
| `udpserver.py` | 最终 L2 服务器，同时支持 L5 中继 |
| `peerclient.py` | L5 选做，client 之间经过 server 互传文件 |
| `测试记录/` | 全部真实测试日志、运行截图和 `summary.json` |
| `测试记录/截图/` | 根据真实终端输出整理生成的 8 张运行截图 |
| `测试文件/` | 测试文本、PNG、目录和 L5 测试文件 |
| `测试工具/` | 自动化测试、测试图片生成、运行截图生成、报告生成脚本 |

## 运行方法

### 1. T0 自检

三个 PowerShell 终端都先 `cd` 到本目录，然后按顺序：

```powershell
python echo.py
python channel.py
python test_client.py
```

`test_client.py` 打印出：

```text
(b'hello', ('127.0.0.1', 9000))
```

说明自检通过。

### 2. L1/T2

```powershell
python l1_server.py
python channel.py
python l1_client.py test_text.txt
```

`channel.py` 保持在 `loss=0.0` 时，`test_text.txt` 和 `l1_received.txt` 的 MD5 应一致。

### 3. L2/T3

保持 `channel.py` 的 `loss=0.0`、`reorder=0.0`：

```powershell
python udpserver.py
python channel.py
python udpclient.py test_text.txt
```

server 输出 `received_test_text.txt`；client 输出发送块数、ACK 数、重传次数、总用时。两端 MD5 应一致。

### 4. T4 丢包

修改 `channel.py`：

```python
loss = 0.05
reorder = 0.0
```

每次修改后必须重启 server、channel、client：

```powershell
python udpserver.py
python channel.py
python udpclient.py test_text.txt
```

### 5. T4 乱序

修改 `channel.py`：

```python
loss = 0.0
reorder = 0.2
```

再次重启三个程序并传输 `test_text.txt`。

### 6. L3 二进制文件

```powershell
python udpclient.py test_image.png
```

server 保存为 `received_test_image.png`。

### 7. L4 目录

```powershell
python udpclient.py test_l4_dir
```

客户端检测到目录后会先临时打包成 `test_l4_dir.zip`，再按普通文件传输。server 保存为 `received_test_l4_dir.zip`。

### 8. L5 client 之间经由 server 互传

先把 `channel.py` 停掉，启动 `udpserver.py`，然后：

```powershell
# 接收方 B
python -u peerclient.py --name B --save-dir peer_out

# 发送方 A（另开一个终端）
python -u peerclient.py --name A --send l5_peer_test.txt --to B
```

B 端会保存为 `peer_out/peer_received_l5_peer_test.txt`，两端 MD5 应一致。

## 提交提示

- 作业要求源码注释要多于代码；源码顶部和每个函数都写了设计说明及解释。
- 报告文件为 `251006128季秀玲.doc`。
- 你不做压缩包，提交时自行把根目录的 `.py` 源码和 `.doc` 报告压缩为 `251006128季秀玲.zip`。
- 测试记录、测试文件和测试工具不属于必交源码，可按老师要求决定是否放入压缩包。
