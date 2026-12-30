# ============================================================
# peerclient.py —— L5（选做）client 之间借 server 互传文件
# 姓名：季秀玲    学号：251006128    班级：网工25
# GitHub 仓库：https://github.com/你的GitHub用户名/udp-file-transfer-lab
#
# 用法：
#   接收方 B（先启动，保持运行）：
#     python -u peerclient.py --name B --save-dir received_peer
#
#   发送方 A（后启动）：
#     python -u peerclient.py --name A --send test_text.txt --to B
#
# 拓扑：
#   A  --->  server(9001)  --->  B
#   A  <---  server(9001)  <---  B
#
# 消息类型：
#   REGISTER / REGISTER_ACK        注册与确认
#   PEER_META / PEER_META_ACK      文件名、总块数、文件大小协商
#   PEER_DATA / PEER_DATA_ACK      按块转发与确认
#   PEER_ERROR                     目标未注册时 server 通知发送方
#
# 说明：
#   - L5 的 DATA 每块 512 字节；
#   - 数据用 base64 放进 JSON，512B 编码后约 684 字符，加头后仍比较小；
#   - server 只根据 payload 里的 to 字段转发，不关心文件内容；
#   - 本文件不经过 channel.py，直接和 server 的 9001 端口通信。
# ============================================================

import argparse
import base64
import hashlib
import json
import os
import socket
import struct
import sys
import time

# ------------------------------------------------------------
# 协议常量
# ------------------------------------------------------------

MAGIC = b"UDPF"                 # 必须和 udpserver.py 的魔数一致
HEADER = struct.Struct("!4sBIH")  # 魔数4B + 类型1B + 块号4B + 长度2B

TYPE_REGISTER = 20
TYPE_REGISTER_ACK = 21
TYPE_PEER_META = 22
TYPE_PEER_META_ACK = 23
TYPE_PEER_DATA = 24
TYPE_PEER_DATA_ACK = 25
TYPE_PEER_ERROR = 26

SERVER = ("127.0.0.1", 9001)    # L5 中继 server
CHUNK_SIZE = 512                # L5 每块 512 字节
TIMEOUT = 2.0                   # 固定 2 秒重传


# ------------------------------------------------------------
# 打包、解包与工具函数
# ------------------------------------------------------------


def pack_packet(ptype, seq, payload=b""):
    """打包成 UDP 数据报。"""
    return HEADER.pack(MAGIC, ptype, seq, len(payload)) + payload


def pack_json(ptype, obj):
    """把 dict 编码成 JSON，再放进本协议的 payload。"""
    payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return pack_packet(ptype, 0, payload)


def unpack_packet(data):
    """解析数据报；非法返回 None。"""
    if len(data) < HEADER.size:
        return None
    magic, ptype, seq, length = HEADER.unpack(data[:HEADER.size])
    if magic != MAGIC:
        return None
    if len(data) != HEADER.size + length:
        return None
    return ptype, seq, data[HEADER.size:]


def unpack_json(payload):
    """把 JSON payload 解成 dict；失败返回 None。"""
    try:
        obj = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return obj if isinstance(obj, dict) else None


def md5_file(path):
    """计算文件 MD5，供接收端打印和报告比对。"""
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()


# ------------------------------------------------------------
# 接收辅助函数
# ------------------------------------------------------------


def recv_one(sock, timeout):
    """等待一个可解析的包；超时或解析失败返回 None。"""
    sock.settimeout(timeout)
    try:
        data, _addr = sock.recvfrom(65535)
    except socket.timeout:
        return None

    pkt = unpack_packet(data)
    if pkt is None:
        return None
    ptype, seq, payload = pkt
    return ptype, seq, payload


def wait_for_json(sock, want_type, predicate, timeout=TIMEOUT):
    """
    在 timeout 秒内等待满足条件的 JSON 消息。
    返回：
      - dict：匹配成功；
      - {"__error__": dict}：server 返回 PEER_ERROR；
      - None：超时。
    """
    deadline = time.monotonic() + timeout
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return None

        pkt = recv_one(sock, left)
        if pkt is None:
            # 可能是超时，也可能是收到了无法解析的包；继续看剩余时间。
            continue

        ptype, _seq, payload = pkt
        if ptype == TYPE_PEER_ERROR:
            return {"__error__": unpack_json(payload) or {}}

        if ptype != want_type:
            continue

        obj = unpack_json(payload)
        if obj is not None and predicate(obj):
            return obj


def send_json(sock, ptype, obj):
    """向 L5 server 发送一条 JSON 控制消息。"""
    sock.sendto(pack_json(ptype, obj), SERVER)


def register(sock, name):
    """向 server 注册自己的名字；失败重试 5 次。"""
    for attempt in range(1, 6):
        send_json(sock, TYPE_REGISTER, {"name": name})
        obj = wait_for_json(
            sock,
            TYPE_REGISTER_ACK,
            lambda o: o.get("name") == name,
        )
        if obj and "__error__" not in obj:
            print(f"[peer] 注册成功: {name}")
            return True
        print(f"[peer] 注册超时/失败，第 {attempt} 次重试")
    return False


# ------------------------------------------------------------
# 接收方 B 的逻辑
# ------------------------------------------------------------


def receiver_loop(sock, name, save_dir):
    """
    接收方主循环。
    server 会把 A 的 META/DATA 原样转发过来，本函数负责：
      1. 收到 META 后打开 peer_received_<文件名>；
      2. 收到 DATA 后按 seq 顺序写入；
      3. 每个 META/DATA 都发 ACK，交给 server 转发回 A；
      4. 收齐总块数后关闭文件并打印 MD5。
    """
    os.makedirs(save_dir, exist_ok=True)

    # current 保存当前正在接收的文件的状态。
    # 收完后 out_file 置为 None，但保留 expected/total，方便对重复的
    # 最后一块继续回 ACK。
    current = None

    print(f"[peer] {name} 已注册，等待别人发文件...")

    while True:
        pkt = recv_one(sock, 1.0)
        if pkt is None:
            continue

        ptype, _seq, payload = pkt
        obj = unpack_json(payload)
        if obj is None:
            continue

        if ptype == TYPE_PEER_META:
            # B 只处理发给自己的 META。
            if obj.get("to") != name:
                continue

            tid = str(obj.get("tid", ""))
            sender = str(obj.get("from", ""))

            # 重复 META：文件已经在接收，重新回 ACK，不重置文件。
            if current is not None and current["tid"] == tid:
                print(f"[peer] 收到重复 META tid={tid}，重发 META_ACK")
                send_json(sock, TYPE_PEER_META_ACK, {
                    "from": name, "to": sender, "tid": tid, "status": "ok",
                })
                continue

            # 如果上一个文件还没收完，拒绝新的 META。
            if current is not None and current["out_file"] is not None:
                print("[peer] 正在接收另一个文件，忽略新的 META")
                continue

            filename = os.path.basename(str(obj.get("filename", "received.bin")))
            filename = filename or "received.bin"
            out_path = os.path.join(save_dir, "peer_received_" + filename)
            total = int(obj.get("total", 0))
            size = int(obj.get("size", 0))

            current = {
                "tid": tid,
                "from": sender,
                "filename": filename,
                "out_path": out_path,
                "total": total,
                "size": size,
                "expected": 0,
                "received": 0,
                "out_file": open(out_path, "wb"),
            }
            print(f"[peer] 收到 META: 文件={filename} 总块数={total} "
                  f"大小={size} 保存为={out_path}")

            send_json(sock, TYPE_PEER_META_ACK, {
                "from": name, "to": sender, "tid": tid, "status": "ok",
            })

        elif ptype == TYPE_PEER_DATA:
            if obj.get("to") != name:
                continue
            if current is None:
                print("[peer] 未收到 META，忽略 DATA")
                continue

            tid = str(obj.get("tid", ""))
            if tid != current["tid"]:
                continue

            seq = int(obj.get("seq", -1))
            sender = str(obj.get("from", ""))

            # 重复块：不写文件，重发 ACK。
            if seq < current["expected"]:
                print(f"[peer] 重复块 {seq}，跳过写入并重发 ACK")
                send_json(sock, TYPE_PEER_DATA_ACK, {
                    "from": name, "to": sender, "tid": tid, "seq": seq,
                })
                continue

            # 非当前期望的块：忽略，让 A 超时重传。
            if seq != current["expected"]:
                print(f"[peer] 乱序/超前块 {seq}，期望 {current['expected']}，丢弃")
                continue

            try:
                chunk = base64.b64decode(str(obj.get("data", "")), validate=True)
            except (ValueError, TypeError):
                print(f"[peer] 块 {seq} 的 base64 数据损坏，丢弃")
                continue

            current["out_file"].write(chunk)
            current["received"] += len(chunk)
            current["expected"] += 1
            print(f"[peer] 收到块 {seq}（{len(chunk)} 字节）")

            # 先回 ACK，再判断是否收齐；这样 A 才能结束。
            send_json(sock, TYPE_PEER_DATA_ACK, {
                "from": name, "to": sender, "tid": tid, "seq": seq,
            })

            if current["expected"] == current["total"]:
                current["out_file"].flush()
                current["out_file"].close()
                current["out_file"] = None
                print("[peer] 文件接收完成")
                print(f"[peer] 输出文件: {current['out_path']}")
                print(f"[peer] 声明大小: {current['size']} 字节，"
                      f"实际写入: {current['received']} 字节")
                print(f"[peer] MD5: {md5_file(current['out_path'])}")

        elif ptype == TYPE_PEER_ERROR:
            print(f"[peer] server 错误: {obj.get('msg')}")


# ------------------------------------------------------------
# 发送方 A 的逻辑
# ------------------------------------------------------------


def sender_main(sock, name, target, path):
    """把本地文件通过 server 中继发给 target。"""
    file_size = os.path.getsize(path)
    total = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    filename = os.path.basename(path)
    tid = f"{int(time.time())}-{os.getpid()}"  # 本次传输的唯一编号

    print(f"[peer] 发送 {filename} 给 {target}，"
          f"大小={file_size} 字节，块数={total}，tid={tid}")

    # 第一步：发 META，等 B 的 META_ACK（经 server 转发）。
    meta = {
        "from": name, "to": target, "tid": tid,
        "filename": filename, "total": total, "size": file_size,
    }
    meta_retries = 0
    while True:
        send_json(sock, TYPE_PEER_META, meta)
        obj = wait_for_json(
            sock, TYPE_PEER_META_ACK,
            lambda o: o.get("tid") == tid and o.get("status") == "ok",
        )
        if obj and "__error__" in obj:
            print(f"[peer] 目标不可达: {obj['__error__'].get('msg')}")
            return 1
        if obj:
            break
        meta_retries += 1
        print(f"[peer] META 等待确认超时，第 {meta_retries} 次重传")

    start = time.perf_counter()
    data_sends = 0
    data_retries = 0
    ack_count = 0

    # 第二步：按 512 字节切块，停等地发，等 B 的 DATA_ACK。
    with open(path, "rb") as f:
        for seq in range(total):
            chunk = f.read(CHUNK_SIZE)
            if not chunk:
                break

            message = {
                "from": name, "to": target, "tid": tid, "seq": seq,
                "data": base64.b64encode(chunk).decode("ascii"),
            }

            retries = 0
            while True:
                send_json(sock, TYPE_PEER_DATA, message)
                obj = wait_for_json(
                    sock, TYPE_PEER_DATA_ACK,
                    lambda o, s=seq: o.get("tid") == tid and o.get("seq") == s,
                )
                if obj and "__error__" in obj:
                    print(f"[peer] 发送中断: {obj['__error__'].get('msg')}")
                    return 1
                if obj:
                    break
                retries += 1
                print(f"[peer] 块 {seq} 等待确认超时，第 {retries} 次重传")

            data_sends += 1 + retries
            data_retries += retries
            ack_count += 1
            if retries:
                print(f"[peer] 块 {seq} 已确认（重传 {retries} 次）")

    elapsed = time.perf_counter() - start
    print("=" * 50)
    print(f"[peer] 本地 MD5: {md5_file(path)}")
    print(f"[peer] 文件块数: {total}")
    print(f"[peer] META 重传次数: {meta_retries}")
    print(f"[peer] DATA 发送次数（含重传）: {data_sends}")
    print(f"[peer] 收到 DATA ACK 次数: {ack_count}")
    print(f"[peer] DATA 重传次数: {data_retries}")
    print(f"[peer] 总用时: {elapsed:.3f} 秒")
    return 0


# ------------------------------------------------------------
# 入口
# ------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(description="L5 client-to-client UDP 文件中继")
    parser.add_argument("--name", required=True, help="本 client 的注册名，例如 A 或 B")
    parser.add_argument("--to", help="发送目标的名字，例如 B")
    parser.add_argument("--send", help="要发送的文件路径")
    parser.add_argument("--save-dir", default=".", help="接收方保存文件的目录")
    args = parser.parse_args()

    if args.send and not args.to:
        print("发送文件时必须指定 --to 目标名")
        sys.exit(2)

    # 每个 peer 使用系统分配的临时 UDP 端口；注册时 server 会记录来源地址。
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    sock.settimeout(TIMEOUT)

    if not register(sock, args.name):
        print("注册失败，请检查 server 是否已启动")
        sock.close()
        sys.exit(1)

    if args.send:
        code = sender_main(sock, args.name, args.to, args.send)
        sock.close()
        sys.exit(code)
    else:
        try:
            receiver_loop(sock, args.name, args.save_dir)
        except KeyboardInterrupt:
            print("\n[peer] 接收方手动退出")
        finally:
            sock.close()


if __name__ == "__main__":
    main()
