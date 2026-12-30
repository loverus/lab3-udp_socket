# ============================================================
# udpclient.py —— 实验3 的 UDP 停等文件传输客户端
# 姓名：季秀玲    学号：251006128    班级：网工25
# GitHub 仓库：https://github.com/你的GitHub用户名/udp-file-transfer-lab
#
# 用法：
#   python udpclient.py test_text.txt
#   python udpclient.py test_text.txt 127.0.0.1 9000
#   python udpclient.py 某个目录
#
# 默认目标 127.0.0.1:9000，即经过 channel.py 转发到 server 的 9001。
# 如果直接连 server，把端口改成 9001。
#
# 功能说明：
#   - T3/L2：每个块带 4 字节序号；server 每块回 ACK；client 超时 2 秒重传；
#   - T5/L3：用二进制方式读写，所以可以传图片、mp3 等二进制文件；
#   - T5/L4：如果传入一个目录，自动打包成 zip 后再传；元信息里协商文件名、
#     总块数和文件大小，server 按 received_<文件名> 保存；
#   - T5/L5：client 之间的中继传输在 peerclient.py 中实现。
#
# 设计说明（对应报告 T1）：
#   包格式 = 11 字节头 + payload
#   头部：magic(4B) + type(1B) + seq(4B) + length(2B)
#   META：总块数(4B) + 文件大小(8B) + 文件名
#   DATA：文件数据，最多 1024B
#   ACK：payload 为空，seq 为被确认的块号
#   停等：发一块 -> 等 ACK -> 超时 2 秒重传 -> 再发下一块
# ============================================================

import hashlib
import os
import shutil
import socket
import struct
import sys
import tempfile
import time
import zipfile

# ------------------------------------------------------------
# 协议常量
# ------------------------------------------------------------

MAGIC = b"UDPF"                 # 4 字节魔数，防止把杂包当成本协议包
TYPE_META = 1                   # 头块：文件名、总块数、文件大小
TYPE_META_ACK = 2               # 对头块的确认
TYPE_DATA = 3                   # 数据块
TYPE_DATA_ACK = 4               # 对数据块的确认

# 头部格式：! 表示网络字节序；4s=4字节魔数，B=1字节类型，
# I=4字节块号，H=2字节长度。总长 11 字节。
HEADER = struct.Struct("!4sBIH")

CHUNK_SIZE = 1024               # 实验规定每块 1024 字节
TIMEOUT = 2.0                   # 固定 2 秒超时


# ------------------------------------------------------------
# 打包、解包与工具函数
# ------------------------------------------------------------


def pack_packet(ptype, seq, payload=b""):
    """把字段打包成一个 UDP 数据报内容。"""
    return HEADER.pack(MAGIC, ptype, seq, len(payload)) + payload


def unpack_packet(data):
    """解析数据报；不是本协议或长度不对则返回 None。"""
    if len(data) < HEADER.size:
        return None
    magic, ptype, seq, length = HEADER.unpack(data[:HEADER.size])
    if magic != MAGIC:
        return None
    if len(data) != HEADER.size + length:
        return None
    return ptype, seq, data[HEADER.size:]


def md5_file(path):
    """计算文件 MD5，用于和 server 端比对。"""
    h = hashlib.md5()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def pack_directory(directory):
    """
    L4 使用：把一个目录打包成临时 zip，作为普通文件发送。
    返回 (zip 路径, zip 文件名, 临时目录路径)。
    """
    base = os.path.basename(os.path.normpath(directory)) or "directory"
    temp_dir = tempfile.mkdtemp(prefix="udp_l4_")
    zip_path = os.path.join(temp_dir, base + ".zip")

    # ZIP_DEFLATED 是普通压缩；只写常规文件，保持相对路径。
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for root, dirs, files in os.walk(directory):
            dirs.sort()
            files.sort()
            for name in files:
                full_path = os.path.join(root, name)
                rel_path = os.path.relpath(full_path, directory)
                zf.write(full_path, rel_path)

    return zip_path, base + ".zip", temp_dir


def recv_matching(sock, want_type, want_seq):
    """
    在 2 秒内等待指定 ACK。
    收到旧 ACK、重复 ACK 或其他包就忽略，直到超时或匹配成功。
    """
    deadline = time.monotonic() + TIMEOUT
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            return False
        sock.settimeout(left)
        try:
            data, _addr = sock.recvfrom(65535)
        except socket.timeout:
            return False
        pkt = unpack_packet(data)
        if pkt is None:
            continue
        ptype, seq, _payload = pkt
        if ptype == want_type and seq == want_seq:
            return True
        # 不匹配的包：可能是延迟到达的旧 ACK，忽略，继续等当前 ACK。


def send_reliable(sock, addr, ptype, seq, payload, want_type, label):
    """
    发一个包并等待 ACK。
    超时后重传，直到收到正确 ACK；返回重传次数。
    """
    packet = pack_packet(ptype, seq, payload)
    retries = 0
    while True:
        sock.sendto(packet, addr)
        if recv_matching(sock, want_type, seq):
            return retries
        retries += 1
        print(f"[client] {label} seq={seq} 等待 ACK 超过 {TIMEOUT} 秒，"
              f"第 {retries} 次重传")


# ------------------------------------------------------------
# 主流程
# ------------------------------------------------------------


def main():
    if len(sys.argv) < 2:
        print("用法: python udpclient.py <文件或目录> [server_ip] [server_port]")
        print("默认: 127.0.0.1 9000（经过 channel.py）")
        sys.exit(1)

    input_path = sys.argv[1]
    server_ip = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1"
    server_port = int(sys.argv[3]) if len(sys.argv) > 3 else 9000
    server_addr = (server_ip, server_port)

    # 如果是目录，L4 自动打包；如果是普通文件，直接发送。
    temp_dir = None
    if os.path.isdir(input_path):
        send_path, filename, temp_dir = pack_directory(input_path)
        print(f"[client] 检测到目录，已自动打包为 {filename}")
    else:
        send_path = input_path
        filename = os.path.basename(input_path)

    file_size = os.path.getsize(send_path)
    if file_size == 0:
        print("[client] 文件为空，本实验请使用非空文件")
        if temp_dir:
            shutil.rmtree(temp_dir, ignore_errors=True)
        sys.exit(1)

    total_blocks = (file_size + CHUNK_SIZE - 1) // CHUNK_SIZE
    print(f"[client] 发送文件={filename} 大小={file_size} 字节 块数={total_blocks}")
    print(f"[client] 目标={server_ip}:{server_port}")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(TIMEOUT)

    # 先发 META，告诉 server 文件名、总块数、文件大小。
    meta_payload = struct.pack("!IQ", total_blocks, file_size) + filename.encode("utf-8")
    start = time.perf_counter()
    meta_retries = send_reliable(sock, server_addr, TYPE_META, 0,
                                 meta_payload, TYPE_META_ACK, "META")
    print(f"[client] 头块已确认（META 重传 {meta_retries} 次）")

    data_sends = 0
    data_ack_count = 0
    data_retries = 0
    retransmitted_blocks = set()

    with open(send_path, "rb") as f:
        for seq in range(total_blocks):
            chunk = f.read(CHUNK_SIZE)
            if not chunk:
                break

            # 停等：发一块，收到 ACK 后再发下一块。
            retries = send_reliable(sock, server_addr, TYPE_DATA, seq,
                                    chunk, TYPE_DATA_ACK, "DATA")

            data_sends += 1 + retries
            data_ack_count += 1
            data_retries += retries
            if retries:
                retransmitted_blocks.add(seq)

            print(f"[client] 块 {seq} 已确认"
                  + (f"（重传 {retries} 次）" if retries else ""))

    elapsed = time.perf_counter() - start
    sock.close()

    # 打印统计信息，供报告 T3/T4/T5 使用。
    print("=" * 50)
    print(f"[client] 本地 MD5: {md5_file(send_path)}")
    print(f"[client] 文件块数: {total_blocks}")
    print(f"[client] DATA 发送次数（含重传）: {data_sends}")
    print(f"[client] 收到 DATA ACK 次数: {data_ack_count}")
    print(f"[client] DATA 重传次数: {data_retries}")
    print(f"[client] 发生过重传的块数: {len(retransmitted_blocks)}")
    print(f"[client] META 重传次数: {meta_retries}")
    print(f"[client] 总用时: {elapsed:.3f} 秒")

    # 临时 zip 在发送完成并打印 MD5 后删除。
    if temp_dir:
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
