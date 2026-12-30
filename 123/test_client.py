# ============================================================
# test_client.py —— T0 自检客户端
# 姓名：季秀玲    学号：251006128    班级：网工25
#
# 注意：这里的目标端口必须写 9000（channel），不能写 9001（真正 server）。
# 如果打印出 (b'hello', ('127.0.0.1', 9000))，说明链路打通。
# ============================================================

import socket

# 创建 UDP socket；UDP 不需要 connect，直接用 sendto 指定目标。
c = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
c.settimeout(2)                              # 最多等 2 秒
c.sendto(b"hello", ("127.0.0.1", 9000))      # 发给 channel
print(c.recvfrom(1024))                      # 打印收到的内容和来源地址
