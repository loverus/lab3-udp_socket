# ============================================================
# channel.py —— 夹在 client 和 server 之间的“不可靠信道”模拟器
# 姓名：季秀玲    学号：251006128    班级：网工25
#
# 拓扑：
#     client  --->  channel(9000)  --->  server(9001)
#     client  <---  channel(9000)  <---  server(9001)
#
# 用法（三步）：
#   1. 先启动 server（监听 9001）
#   2. 再运行本程序： python channel.py
#   3. client 把“server 地址”填成 127.0.0.1:9000
#
# 说明：
#   - 本文件由课程提供，本实验只修改开头的几个实验参数。
#   - 丢哪些包由 seed 决定；seed 必须改成自己的学号。
#   - loss/reorder 改完以后必须重启 channel.py 才会生效。
#   - 本程序只负责“使坏”，不解析文件传输协议本身。
# ============================================================

from socket import *
import random
import threading

# ============ 实验设置（要改就改这里）============

loss = 0.0       # 丢包率：0~1；填 0.05 表示丢 5%（T4 用）
delay = 0        # 时延：毫秒；每个包都晚这么多毫秒再转发
reorder = 0.0    # 乱序率：0~1；被选中的包额外多等 0.03~0.12 秒（T4 用）
dup = 0.0        # 重复率：0~1；被选中的包会再发一份一模一样的
seed = 251006128 # 随机种子：本实验用自己的学号

listen_port = 9000  # channel 自己监听的端口
server_port = 9001  # 真 server 的端口

# =============================================

# 每个 seed 对应固定的伪随机序列，所以同一学号每次丢的包一样。
rng = random.Random(seed)

# AF_INET = IPv4；SOCK_DGRAM = UDP。
channelSocket = socket(AF_INET, SOCK_DGRAM)
channelSocket.bind(('', listen_port))
print('channel 已启动，监听端口', listen_port, '，转发到端口', server_port)

serverAddr = ('127.0.0.1', server_port)  # 真 server 的地址
clientAddr = None                        # 第一个发包的记为 client
dropped = 0                              # 已经丢了多少个包

# channel 是一个无限循环的 UDP 转发器：
# 收到 client 的包就转给 server，收到 server 的包就转回 client。
while True:
    data, addr = channelSocket.recvfrom(65535)  # 65535 防止截断
    if clientAddr is None:
        clientAddr = addr
        print('client 已接入：', addr)

    # 判断这个包是谁发的：client 发的转给 server，server 发的转回 client
    if addr == clientAddr:
        destAddr = serverAddr
    else:
        destAddr = clientAddr

    # --- 使坏1：丢包。这个包直接扔掉，就像它从未出现过 ---
    if rng.random() < loss:
        dropped = dropped + 1
        print('丢掉一个包（已丢', dropped, '个）')
        continue

    # --- 使坏2：重复。先偷偷多发一份一模一样的 ---
    if rng.random() < dup:
        channelSocket.sendto(data, destAddr)

    # --- 使坏3：时延和乱序 ---
    wait = delay / 1000  # 毫秒换算成秒
    if rng.random() < reorder:
        # 被选中的包额外多等一会儿，后发的包可能跑到它前面。
        wait = wait + rng.uniform(0.03, 0.12)

    if wait > 0:
        # threading.Timer：定一个闹钟，wait 秒后再执行发送。
        # 被延迟的包在“闹钟”里等着，不会挡住后面包的收发。
        timer = threading.Timer(wait, channelSocket.sendto, args=(data, destAddr))
        timer.start()
    else:
        channelSocket.sendto(data, destAddr)
