# ============================================================
# udpserver.py —— 实验3 的 UDP 文件接收服务器
# 姓名：季秀玲    学号：251006128    班级：网工25
# GitHub 仓库：https://github.com/你的GitHub用户名/udp-file-transfer-lab
#
# 功能一（T2/T3/T4/T5-L3/L4）：
#   监听 127.0.0.1:9001，接收 client 通过 channel(9000) 转发来的文件；
#   先收 META（文件名、总块数、文件大小），再按 seq 顺序收 DATA；
#   每收一块回 DATA_ACK；重复块只重发 ACK，不重复写文件。
#
# 功能二（T5-L5 选做）：
#   同时作为 client 之间的中继服务器：
#   维护“名字 -> UDP 地址”的注册表，转发 META、DATA 和 ACK，
#   用 PEER_ERROR 通知发送方“目标尚未注册”。
#
# 用法：
#   python udpserver.py
#   默认监听 127.0.0.1:9001，接收文件保存为 received_<原文件名>。
#
# 设计说明（对应报告 T1）：
#   每个 UDP 包 = 11 字节固定头 + payload
#   头部 = magic(4B) + type(1B) + seq(4B) + length(2B)
#   META：总块数(4B) + 文件大小(8B) + 文件名
#   DATA：文件数据，最多 1024B
#   ACK ：payload 为空，seq 为被确认的块号
# ============================================================

import hashlib
import json
import os
import socket
import struct

# ------------------------------------------------------------
# 协议常量
# ------------------------------------------------------------

MAGIC = b"UDPF"                 # 4 字节魔数，防止把杂包当成本协议包

# 文件传输协议的类型编号
TYPE_META = 1                   # 头块：文件名、总块数、文件大小
TYPE_META_ACK = 2               # 对头块的确认
TYPE_DATA = 3                   # 数据块
TYPE_DATA_ACK = 4               # 对数据块的确认

# L5 client-to-client 中继协议的类型编号
TYPE_REGISTER = 20              # client 向 server 注册自己的名字
TYPE_REGISTER_ACK = 21          # server 对注册的确认
TYPE_PEER_META = 22             # A 发给 B 的文件元信息
TYPE_PEER_META_ACK = 23         # B 对文件元信息的确认
TYPE_PEER_DATA = 24             # A 发给 B 的数据块
TYPE_PEER_DATA_ACK = 25         # B 对数据块的确认
TYPE_PEER_ERROR = 26            # server 通知发送方：目标不可达

# 头部格式：! = 网络字节序；4s = 4 字节、B = 1 字节、I = 4 字节、H = 2 字节
HEADER = struct.Struct("!4sBIH")

# 所有 L5 相关类型，server 收到后交给 peer 处理函数，而不是文件接收逻辑
PEER_TYPES = {
    TYPE_REGISTER,
    TYPE_REGISTER_ACK,
    TYPE_PEER_META,
    TYPE_PEER_META_ACK,
    TYPE_PEER_DATA,
    TYPE_PEER_DATA_ACK,
    TYPE_PEER_ERROR,
}

# ------------------------------------------------------------
# 打包、解包与工具函数
# ------------------------------------------------------------


def pack_packet(ptype, seq, payload=b""):
    """把“头部 + payload”打包成一个 UDP 数据报的 bytes。"""
    return HEADER.pack(MAGIC, ptype, seq, len(payload)) + payload


def unpack_packet(data):
    """
    解析 UDP 数据报。
    如果长度不足、魔数不对或 length 字段和实际长度不一致，返回 None。
    """
    if len(data) < HEADER.size:
        return None
    magic, ptype, seq, length = HEADER.unpack(data[:HEADER.size])
    if magic != MAGIC:
        return None
    if len(data) != HEADER.size + length:
        return None
    return ptype, seq, data[HEADER.size:]


def pack_json(ptype, obj):
    """L5 的元信息/确认消息用 JSON 编码成 payload。"""
    payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return pack_packet(ptype, 0, payload)


def unpack_json(payload):
    """把 L5 的 JSON payload 解成 dict；失败返回 None。"""
    try:
        obj = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(obj, dict):
        return None
    return obj


def md5_file(path):
    """分块计算文件 MD5，避免一次读入大文件占用太多内存。"""
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()


# ------------------------------------------------------------
# L5 中继逻辑
# ------------------------------------------------------------


def handle_peer_packet(ptype, payload, addr, sock, peers):
    """
    处理 client-to-client 的控制消息。

    peers 是一个字典：名字 -> (ip, port)。
    server 只做“登记”和“按 to 字段转发”，不解析文件内容。
    """
    obj = unpack_json(payload)
    if obj is None:
        print("[peer] 收到无法解析的 JSON，忽略")
        return

    # 1) 注册：把来源地址记到 peers 里，然后回 REGISTER_ACK。
    if ptype == TYPE_REGISTER:
        name = str(obj.get("name", "")).strip()
        if not name:
            print("[peer] 注册消息缺少 name，忽略")
            return
        peers[name] = addr
        print(f"[peer] 注册: {name} -> {addr}")
        ack = pack_json(TYPE_REGISTER_ACK, {"name": name, "status": "ok"})
        sock.sendto(ack, addr)
        return

    # 2) 转发：META/DATA/ACK 都根据 payload 里的 to 字段寻找目标。
    if ptype in (TYPE_PEER_META, TYPE_PEER_DATA,
                 TYPE_PEER_META_ACK, TYPE_PEER_DATA_ACK):
        target_name = str(obj.get("to", ""))
        target_addr = peers.get(target_name)

        if target_addr is None:
            # 目标没有注册：给发送方回一个错误，而不是让发送方一直等。
            print(f"[peer] 目标未注册: to={target_name}，通知 {addr}")
            err = pack_json(TYPE_PEER_ERROR, {
                "from": "server",
                "to": str(obj.get("from", "")),
                "msg": f"peer '{target_name}' is not registered",
            })
            sock.sendto(err, addr)
            return

        # 原样转发，保持发送方和接收方的 from/to/tid/seq 字段不变。
        sock.sendto(pack_packet(ptype, 0, payload), target_addr)
        print(f"[peer] 转发 type={ptype} from={obj.get('from')} "
              f"to={target_name} seq={obj.get('seq', '-')}")
        return

    # 3) 其他 L5 类型：记录后忽略。
    print(f"[peer] 忽略未知/非转发类型 {ptype}")


# ------------------------------------------------------------
# 主程序：一个 UDP socket 同时处理文件接收和 L5 中继
# ------------------------------------------------------------


def main():
    host = "127.0.0.1"
    port = 9001

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((host, port))
    print(f"[server] 监听 {host}:{port}")

    # L5 的注册表：名字 -> (ip, port)
    peers = {}

    # 文件接收状态
    started = False
    total_blocks = 0
    declared_size = 0
    expected = 0
    received_bytes = 0
    duplicate_count = 0
    out_file = None
    out_path = None

    while True:
        data, addr = sock.recvfrom(65535)
        pkt = unpack_packet(data)
        if pkt is None:
            print("[server] 收到无法解析的包，忽略")
            continue

        ptype, seq, payload = pkt

        # L5 类型先分流；它们不影响文件接收状态。
        if ptype in PEER_TYPES:
            handle_peer_packet(ptype, payload, addr, sock, peers)
            continue

        # -------------------- 文件接收：META --------------------
        if ptype == TYPE_META:
            if len(payload) < 12:
                print("[server] META 长度不足，忽略")
                continue

            # META payload：总块数 4B + 文件大小 8B + 文件名
            total = struct.unpack("!I", payload[:4])[0]
            size = struct.unpack("!Q", payload[4:12])[0]
            raw_name = payload[12:].decode("utf-8", errors="replace")
            # 只取文件名，防止 "../" 之类的路径穿越。
            filename = os.path.basename(raw_name.replace("\\", "/")) or "received.bin"

            # out_file is None：当前没有正在接收的传输，可以开始新传输。
            # 这样一次 server 运行可以接收多个文件；如果前一个已完成，
            # 也可以继续接收新的 META。
            if out_file is None:
                started = True
                total_blocks = total
                declared_size = size
                expected = 0
                received_bytes = 0
                duplicate_count = 0
                out_path = "received_" + filename
                out_file = open(out_path, "wb")
                print(f"[server] META: 文件名={filename} 总块数={total} "
                      f"文件大小={size} 保存为={out_path}")
            else:
                # 当前文件还在传，重复 META 不重置文件，只重发 ACK。
                print("[server] 收到重复 META，不重置文件，只重发 META_ACK")

            # 不管 META 是不是重复，都回 META_ACK。
            sock.sendto(pack_packet(TYPE_META_ACK, 0), addr)

        # -------------------- 文件接收：DATA --------------------
        elif ptype == TYPE_DATA:
            if not started:
                print(f"[server] 未收到 META，忽略 DATA seq={seq}")
                continue

            # 重复或迟到的块：不写入，只重发 ACK。
            # 这是“最后一个 ACK 丢失后 client 重传”能正确结束的关键。
            if seq < expected:
                duplicate_count += 1
                print(f"[server] 重复块 {seq}，跳过写入并重发 ACK")
                sock.sendto(pack_packet(TYPE_DATA_ACK, seq), addr)
                continue

            if out_file is None:
                # 文件已收完，又收到一个 seq >= expected 的块，忽略即可。
                print(f"[server] 已完成传输，忽略 DATA seq={seq}")
                continue

            # 只接受当前期望的块；未来块不写入，也不 ACK。
            if seq != expected:
                print(f"[server] 乱序/超前块 {seq}，期望 {expected}，丢弃")
                continue

            # 正确顺序的块：写文件，回 ACK，期望块号 +1。
            out_file.write(payload)
            received_bytes += len(payload)
            print(f"[server] 收到块 {seq}（{len(payload)} 字节）")
            expected += 1
            sock.sendto(pack_packet(TYPE_DATA_ACK, seq), addr)

            # 收齐所有块后关闭文件，打印字节数和 MD5。
            if expected == total_blocks:
                out_file.flush()
                out_file.close()
                out_file = None
                print("[server] 文件接收完成")
                print(f"[server] 输出文件: {out_path}")
                print(f"[server] 声明大小: {declared_size} 字节，实际写入: {received_bytes} 字节")
                print(f"[server] MD5: {md5_file(out_path)}")
                print(f"[server] 重复块次数: {duplicate_count}")

        else:
            print(f"[server] 忽略未知包类型 {ptype}")


if __name__ == "__main__":
    main()
