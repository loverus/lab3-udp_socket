

import socket

# 创建 UDP socket；UDP 不需要 connect，直接用 sendto 指定目标。
c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
c.settimeout(2)                              # 最多等 2 秒
c.sendto(b"hello", ("127.0.0.1", 9000))      # 发给 channel
print(c.recvfrom(1024))                      # 打印收到的内容和来源地址
