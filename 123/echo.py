# ============================================================
# echo.py —— T0 自检用的临时回声服务器
# 姓名：季秀玲    学号：251006128    班级：网工25
#
# 作用：收到什么就原样回什么，用来确认端口、地址和 channel 是否打通。
# 运行：先启动本文件，再启动 channel.py，最后运行 test_client.py。
# ============================================================

import socket

# 创建 UDP socket，并绑定到 server 的 9001 端口。
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 9001))

print("echo server 已启动，监听 127.0.0.1:9001")

while True:
    data, addr = s.recvfrom(1024)       # 收到一个 UDP 数据报
    print("echo 收到:", data, "来自:", addr)  # 打印出来，方便观察
    s.sendto(data, addr)                # 原样发回给来源地址
