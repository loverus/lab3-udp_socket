# ============================================================
# l1_server.py —— T2/L1 无确认接收端
# 姓名：季秀玲    学号：251006128    班级：网工25
#
# L1 只要求“先传一个文本文件，不管丢包”：
#   - 不检查块号；
#   - 不发送 ACK；
#   - 不重传；
#   - 收到一块就按到达顺序直接写文件。
#
# client 在最后发一个“空数据报”作为结束标记，server 收到空数据报后
# 关闭文件并打印字节数和 MD5。该版本仅用于 T2 的实验记录。
# ============================================================

import hashlib
import socket

# 绑定真正 server 的 9001 端口；client 通过 channel(9000) 把数据转过来。
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("127.0.0.1", 9001))
print("L1 server 已启动，监听 127.0.0.1:9001")

# 固定输出文件名，便于后面用 MD5 和源文件比对。
out_path = "l1_received.txt"
f = open(out_path, "wb")
total_bytes = 0

while True:
    data, addr = s.recvfrom(65535)  # UDP 数据报最大 65535 字节
    if not data:
        # 空数据报是 client 约定的结束标记；L1 不保证它一定到达，
        # 所以 L1 只在 loss=0 的条件下做验收。
        break
    f.write(data)                   # 按“到达顺序”写，不做任何排序
    total_bytes += len(data)

f.close()
print("L1 收到", total_bytes, "字节")

# 计算接收文件的 MD5，供报告中的 T2 验收使用。
h = hashlib.md5()
with open(out_path, "rb") as fp:
    h.update(fp.read())
print("L1 输出文件:", out_path)
print("L1 MD5:", h.hexdigest())
