# ============================================================
# l1_client.py —— T2/L1 无确认发送端
# 姓名：季秀玲    学号：251006128    班级：网工25
#
# L1 只做最朴素的事：
#   - 把文件按 1024 字节切块；
#   - 逐块 sendto 到 channel(9000)；
#   - 不等待 ACK、不编号、不超时重传；
#   - 最后发一个空数据报作为结束标记。
# ============================================================

import socket
import sys
import time

if len(sys.argv) < 2:
    print("用法: python l1_client.py <文件>")
    sys.exit(1)

path = sys.argv[1]
print("L1 准备发送:", path)

# 创建 UDP socket；目标写成 channel 的 9000，而不是 server 的 9001。
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
count = 0

# 二进制模式打开，避免 Windows 文本模式改变换行符；
# 这样 L1 传文本文件时也能保证字节级一致。
with open(path, "rb") as f:
    while True:
        chunk = f.read(1024)
        if not chunk:
            break
        s.sendto(chunk, ("127.0.0.1", 9000))
        count += 1

# 空数据报作为结束标记。L1 不保证可靠性，只用于 loss=0 的自测。
s.sendto(b"", ("127.0.0.1", 9000))
print("L1 已发送", count, "块，最后发送了空数据报结束标记")

# 给 UDP 数据报一点时间离开本机，避免进程立刻退出。
time.sleep(0.5)
