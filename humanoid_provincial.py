#!/usr/bin/python
# -*- coding: utf-8 -*-
"""
================================================================
2026 CAIR 国赛 人形机器人程序（基于省赛版 6688.py 改造）
任务二：障碍跨越（国赛与省赛相同）
任务三：物品分拣（国赛：两轮 + 指令由车型机器人通信传递）
================================================================
【与车型机器人的通信协议 —— UGOT 局域网广播】（让车队按此实现）：
  原理：车型的 got.send_broadcast_message() 实际是在局域网发
        UDP 广播（255.255.255.255，端口 25880+频道号）。
        人形（Yanshee/树莓派）直接用原生 socket 监听同一端口即可收到，
        本文件已内置解码器，纯标准库实现，树莓派无需安装任何依赖。
  车型端要求（3 行代码）：
      got.enable_broadcast()            # 必须先开启广播
      got.set_broadcast_channel(0)      # 频道必须与下方 UGOT_CHANNEL 一致
      got.send_broadcast_message('6688 1 green A')   # 消息格式见下
  消息格式（ASCII，总长不超过 20 字符，UGOT 固件上限）：
      第一轮: "6688 1 <color> <region>"  例: "6688 1 green A"
      第二轮: "6688 2 <color> <region>"  例: "6688 2 red B"
      color: red / green / blue（也可发中文 红/绿/蓝）
      region: A / B
  人形收到每条指令后会立刻广播回执 "6688 ACK1" / "6688 ACK2"，
  车型可用 got.get_broadcast_message() 收到回执后停止重发。
  演示现场两台机器人连同一个热点（不能开 AP 隔离）。
【还需要现场标定的部分】（搜索 TODO）：
  - 第二轮全部路径（第一轮结束后机器人站在置物筐前，到 N 高台
    再回筐的步数/平移/转向都需要重新标定）
  - BASKET_DIST（筐前居中的正向距离，评分要求 0~3cm）
================================================================
"""
from time import sleep

import cv2
import os
import time
import numpy as np
import YanAPI
import math
import subprocess
import sys
import threading
import socket
import re
try:
    from queue import Queue      # Python 3
except ImportError:
    from Queue import Queue      # Python 2（树莓派旧系统）

# ================= 配置区（赛前检查） =================
ip = "192.168.x.x"  # 改成你的人形机器人树莓派IP        # 人形机器人树莓派 IP（现场确认后修改）
UGOT_CHANNEL = 0             # 广播频道，必须与车型 set_broadcast_channel(0) 一致
TEAM_TAG = "6688"            # 消息前缀（防赛场其他队 UGOT 广播串扰）
USE_BASKET_CENTERING = False  # 放筐前是否启用 AprilTag 闭环居中（标定好后改 True）

TAG_IDS = [1, 2, 3]          # 扫描的AprilTag ID列表(1,2,3)
TARGET_DIST = [0.17, 0.20]    # 目标距离（17cm/20cm）
TOLERANCE = 0.04             # 允许误差±4cm
HOR_BIAS = 0.035             # 横向偏移误差±3.5cm
DEBUG = True
INITIAL_ANGLE = 0.0          # 初始角度

# 置物筐对应的 AprilTag（规程附加说明：1=红筐 2=绿筐 3=蓝筐）
BASKET_TAG = {'red': 1, 'green': 2, 'blue': 3}
# TODO(标定): 放筐前正向距离，评分要求 0~3cm，现场标定后填入
BASKET_DIST = {'red': 0.03, 'green': 0.03, 'blue': 0.03}


# ================= [国赛新增] 车型机器人指令通信 =================
_cmd_queue = Queue()
_cmd_server_sock = None


def _cmd_server_loop():
    """后台线程：监听车型机器人发来的指令，逐行放入队列"""
    global _cmd_server_sock
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", CMD_PORT))
    srv.listen(1)
    _cmd_server_sock = srv
    print("[通信] 指令服务已启动，端口 {}，等待车型机器人连接...".format(CMD_PORT))
    while True:
        try:
            conn, addr = srv.accept()
            print("[通信] 收到连接: {}".format(addr))
            f = conn.makefile('r')
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    cmd = json.loads(line)
                    print("[通信] 收到指令: {}".format(cmd))
                    _cmd_queue.put(cmd)
                except ValueError:
                    print("[通信] 无法解析的行: {}".format(line))
            conn.close()
        except Exception as e:
            print("[通信] 连接异常: {}".format(e))


def start_cmd_server():
    t = threading.Thread(target=_cmd_server_loop)
    t.daemon = True
    t.start()


# ================= 指令输入框（调试/测试用） =================
# 支持格式示例：
#   蓝色a 红色b          → 第1轮:蓝色/A区  第2轮:红色/B区
#   green a red b        → 同上（英文）
#   绿A 红B              → 紧凑写法
#   blueA redB           → 无空格也行
#   只输一个如 "红色b"    → 只跑一轮（第二轮用第一轮的默认值）
COLOR_CN = {'red': '红色', 'green': '绿色', 'blue': '蓝色'}

def _parse_one(token):
    """解析单个 token 如 '蓝色a' 或 'redB'，返回 (color, region) 或 None"""
    t = token.strip()
    if not t:
        return None
    color_map = {
        '红': 'red', '红色': 'red', 'red': 'red', 'Red': 'red',
        '绿': 'green', '绿色': 'green', 'green': 'green', 'Green': 'green',
        '蓝': 'blue', '蓝色': 'blue', 'blue': 'blue', 'Blue': 'blue',
    }
    # 区域字符必须在 token 末尾（避免 'blue' 里的 'b' 误匹配为 B 区）
    region_map = {
        'a': 'A', 'A': 'A',
        'b': 'B', 'B': 'B',
    }
    color = None
    region = None
    for k, v in color_map.items():
        if k in t:
            color = v
            break
    # 区域匹配：token 去掉颜色关键词后，末尾必须是 a/A/b/B
    t_tail = t[-1] if t else ''
    for k, v in region_map.items():
        if t_tail.lower() == k.lower():
            region = v
            break
    if color and region:
        return (color, region)
    return None


def input_commands():
    """
    阻塞等待用户从终端/SSH 输入两轮分拣指令。
    返回 [(color1, region1), (color2, region2)]
    用法：在终端里程序会显示提示，你直接打字回车即可
    """
    print("\n" + "=" * 50)
    print("  【任务三 指令输入】")
    print("  输入两轮分拣指令，空格分隔")
    print("  示例: 蓝色a 红色b")
    print("        green a red b")
    print("        绿A 红B")
    print("  颜色: 红/绿色/蓝 / red/green/blue")
    print("  区域: a/A / b/B")
    print("=" * 50)

    while True:
        try:
            raw = input("\n>>> 请输入指令（如：蓝色a 红色b）: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\n[输入中断，使用默认: 红/A → 绿/B]")
            return [('red', 'A'), ('green', 'B')]

        if not raw:
            print("[空输入] 请重新输入，或 Ctrl+C 退出使用默认值")
            continue

        # 按空格拆分，合并到 tokens
        parts = raw.split()
        results = []
        # 尝试两两配对: ["蓝色", "a", "红色", "b"] → [("蓝色","a"), ("红色","b")]
        # 也兼容: ["蓝色a", "红色b"] → 同上
        i = 0
        while i < len(parts):
            # 先尝试当前 token 单独解析（如 "蓝色a"）
            parsed = _parse_one(parts[i])
            if parsed:
                results.append(parsed)
                i += 1
                continue
            # 否则尝试和下一个 token 拼接（如 "蓝色" + "a"）
            if i + 1 < len(parts):
                parsed = _parse_one(parts[i] + parts[i + 1])
                if parsed:
                    results.append(parsed)
                    i += 2
                    continue
            # 都不行，跳过
            print("[无法识别]: {}".format(parts[i]))
            i += 1

        if len(results) == 0:
            print("[错误] 未识别到任何有效指令，请按格式重试")
            continue

        # 只有1条时，复制为两轮（第二轮同第一轮）
        if len(results) == 1:
            results.append(results[0])
            print("[只有1条指令，第二轮将重复: {}{}]".format(
                COLOR_CN.get(results[0][0], results[0][0]), results[0][1]))

        # 超过2条只取前2条
        if len(results) > 2:
            print("[注意] 输入了{}条指令，只取前2条".format(len(results)))
            results = results[:2]

        print("\n[确认指令]")
        for idx, (c, r) in enumerate(results, 1):
            print("  第{}轮: {}色 / {}区 → 执行 main_put_{}".format(
                idx, COLOR_CN.get(c, c), r,
                {'A': {'green': 'ag', 'red': 'ar', 'blue': 'ab'},
                 'B': {'green': 'bg', 'red': 'br', 'blue': 'bb'}}[r][c]))
        return results


def wait_car_command(timeout=300):
    """阻塞等待车型机器人传来的下一条指令，返回 dict"""
    print("[通信] 等待车型机器人传递分拣指令...")
    try:
        cmd = _cmd_queue.get(timeout=timeout)
    except Exception:
        print("[通信] 等待超时（{}秒），使用默认指令 红/A 测试".format(timeout))
        cmd = {"color": "red", "region": "A"}
    return cmd


def normalize_cmd(cmd):
    """兼容车型发来的中文/英文格式，返回 ('red'/'green'/'blue', 'A'/'B')"""
    color_map = {'red': 'red', 'green': 'green', 'blue': 'blue',
                 u'红': 'red', u'红色': 'red', u'绿': 'green', u'绿色': 'green',
                 u'蓝': 'blue', u'蓝色': 'blue'}
    region_map = {'A': 'A', 'B': 'B', 'a': 'A', 'b': 'B',
                  u'A区': 'A', u'B区': 'B', u'甲': 'A', u'乙': 'B'}
    c = str(cmd.get('color', ''))
    r = str(cmd.get('region', ''))
    color = None
    for k, v in color_map.items():
        if k in c:
            color = v
            break
    region = None
    for k, v in region_map.items():
        if k in r:
            region = v
            break
    if color is None:
        color = 'red'
        print("[警告] 指令中无颜色，默认 red")
    if region is None:
        region = 'A'
        print("[警告] 指令中无区域，默认 A")
    return color, region


# ================= 基础动作/工具函数（与省赛版一致） =================
def turn_left_mini_custom(rep=1):
    print("左转微调 {} 次 (抓取小左转3.1)".format(rep))
    YanAPI.sync_play_motion(name="抓取小左转3.1", repeat=rep)
    time.sleep(0.1)


def turn_right_mini_custom(rep=1):
    print("右转微调 {} 次 (抓取小右转2.2)".format(rep))
    YanAPI.sync_play_motion(name="抓取小右转2.2", repeat=rep)
    time.sleep(0.1)


def horizontal_fix_to_center(bias=HOR_BIAS, max_attempts=10):
    """横向偏移修正到 0（用于对准标签/筐）"""
    print("\n===== 开始横向偏移修正，目标偏移 0m，允许误差 ±{:.2f}m =====".format(bias))
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        ret = YanAPI.get_aprilTag_recognition_status()
        if not ret.get('data', {}).get('AprilTagStatus'):
            print("未检测到任何Tag，等待2秒...")
            time.sleep(2)
            continue
        found = False
        for info in ret['data']['AprilTagStatus']:
            if info['id'] in TAG_IDS:
                found = True
                dis_hor = info["position-x"]
                print("目标Tag {} 水平偏移: {:.3f}m".format(info['id'], dis_hor))
                if dis_hor > bias:
                    print("偏移偏右，执行右移")
                    YanAPI.sync_play_motion("抓取右平移4.0")
                    time.sleep(0.5)
                elif dis_hor < -bias:
                    print("偏移偏左，执行左移")
                    YanAPI.sync_play_motion("抓取左平移4.0")
                    time.sleep(0.5)
                else:
                    print("横向偏移在允许范围内，修正完成")
                    return True
                break
        if not found:
            print("未检测到目标Tag (ID {})，等待1秒...".format(TAG_IDS))
            time.sleep(1)
        time.sleep(0.3)
    print("横向修正失败，达到最大尝试次数")
    return False


def angleFix_custom(target, bias=3, max_attempts=20):
    """自定义角度校准，使用新微调动作"""
    print("开始角度校准 (自定义)，目标: {:.2f}°，允许误差: {}°".format(target, bias))
    target_norm = target % 360
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        current = getCurrentAngle()
        current_norm = current % 360
        diff = current_norm - target_norm
        if diff > 180:
            diff -= 360
        elif diff < -180:
            diff += 360
        print("尝试 {}/{}: 当前 {:.2f}° (归一化 {:.2f}°), 偏差 {:.2f}°".format(
            attempts, max_attempts, current, current_norm, diff))
        if abs(diff) <= bias:
            print("校准完成，偏差 {:.2f}°".format(diff))
            return True
        if diff > 0:
            turn_right_mini_custom()
        else:
            turn_left_mini_custom()
        time.sleep(0.5)
    print("校准失败，达到最大尝试次数")
    return False


def start_april_detect01(tag_ids=[1, 2, 3], tag_size=0.05):
    tags = [{'id': tid, 'size': tag_size} for tid in tag_ids]
    ret = YanAPI.start_aprilTag_recognition(tags, enableStream=False)
    if ret.get('code') != 0:
        print("启动AprilTag识别失败: {}".format(ret))
        return False
    print("已启动AprilTag识别，目标ID: {}".format(tag_ids))
    return True


def left_turn_180(initial_angle):
    """左转180°，使用大幅动作'抓取大左转1.0'，再微调"""
    print("\n===== 开始左转180° =====")
    target = initial_angle + 180
    print("初始角度: {:.2f}°, 目标角度: {:.2f}°".format(initial_angle, target))
    YanAPI.sync_play_motion("抓取大左转1.0", repeat=1)
    YanAPI.sync_play_motion("抓取大左转1.0", repeat=1)
    YanAPI.sync_play_motion("抓取大左转1.0", repeat=1)
    YanAPI.sync_play_motion("抓取大左转1.0", repeat=1)
    time.sleep(1)
    success = angleFix_custom(target=target, bias=3)
    if success:
        final = getCurrentAngle()
        print("左转180°成功，最终角度: {:.2f}°".format(final))
    else:
        print("左转180°失败")
    return success


def forward_distance_fix_to_target(target=None, tolerance=TOLERANCE, max_attempts=20):
    """距离修正（目标取 TARGET_DIST）"""
    if target is None:
        target = TARGET_DIST
    if isinstance(target, list):
        target = target[0]
    print("\n===== 开始距离修正，目标距离: {:.2f}m，允许误差: ±{:.2f}m =====".format(target, tolerance))
    attempts = 0
    last_dist = None
    same_count = 0
    while attempts < max_attempts:
        attempts += 1
        ret = YanAPI.get_aprilTag_recognition_status()
        if not ret.get('data', {}).get('AprilTagStatus'):
            print("未检测到任何Tag，等待1秒...")
            time.sleep(1)
            continue
        found = False
        for info in ret['data']['AprilTagStatus']:
            if info['id'] in TAG_IDS:
                found = True
                dist = info["position-z"]
                print("检测到目标Tag {}，正向距离: {:.3f}m".format(info['id'], dist))
                if last_dist is not None and abs(dist - last_dist) <= 0.01:
                    same_count += 1
                    print("距离未变化 (连续 {}/5)".format(same_count))
                else:
                    same_count = 0
                last_dist = dist
                if same_count >= 5:
                    print("连续 5 次距离未变化 (±1cm)，修正结束")
                    return True
                if dist > target + tolerance:
                    print("距离过大，前进")
                    sleep(1)
                    if dist < 0.48:
                        print("距离约0.45m，连续前进四次")
                        for _ in range(6):
                            YanAPI.sync_play_motion("前进1步新3.0", repeat=1)
                        time.sleep(1)
                        print("四次前进完成，距离修正结束")
                        return True
                    else:
                        YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
                elif dist >= target - tolerance:
                    print("距离在目标范围内，修正完成")
                    return True
                else:
                    print("距离过近，无需后退，修正完成")
                    return True
                break
        if not found:
            print("未检测到目标Tag (ID {})，等待1秒...".format(TAG_IDS))
            time.sleep(1)
        time.sleep(0.5)
    print("达到最大尝试次数，修正未完成")
    return False


def move_forward():
    try:
        print(YanAPI.sync_play_motion("walk", "forward", repeat=1))
    except Exception as e:
        print("前进失败: {}".format(e))


def face_recognition():
    try:
        res = YanAPI.sync_do_face_recognition('recognition')
        if res is not None:
            recognition = res['data']['recognition']
            if recognition:
                result_name = recognition["name"]
                print("识别结果:", result_name)
                return result_name
    except Exception as e:
        print('人脸识别异常: {}'.format(e))
    return 'none'


def tts(content):
    try:
        YanAPI.sync_do_tts(content, True)
    except Exception as e:
        print('TTS播放失败: {}'.format(e))


def get_infrared_distance():
    """获取近红外传感器数据"""
    try:
        res = YanAPI.get_sensors_infrared()
        if res and 'data' in res and 'infrared' in res['data']:
            return res['data']['infrared'][0]['value']
        return None
    except Exception as e:
        print('获取近红外数据异常: {}'.format(e))
        return None


# ========== 颜色阈值常量 ==========
LOWER_GREEN = np.array([40, 100, 100])
UPPER_GREEN = np.array([80, 255, 255])

LOWER_BLUE = np.array([100, 50, 46])
UPPER_BLUE = np.array([120, 255, 245])

LOWER_RED = np.array([156, 40, 46])
UPPER_RED = np.array([180, 255, 255])

COLOR_RANGES = {
    'green': (LOWER_GREEN, UPPER_GREEN),
    'blue': (LOWER_BLUE, UPPER_BLUE),
    'red': (LOWER_RED, UPPER_RED),
}
COLOR_CN = {'red': u'红色', 'green': u'绿色', 'blue': u'蓝色'}

# ========== AprilTag 区域距离配置 ==========
REGION_RANGES = {
    'A': (0.62, 0.65),
    'B': (0.20, 0.23),
}

# ========== [国赛] 任务三目标（由车型机器人传递设置） ==========
TASK3_TARGET_COLOR = None
TASK3_TARGET_REGION = None


def init():
    global ip_addr
    YanAPI.yan_api_init(ip_addr)
    if DEBUG:
        print("初始化完成，连接到服务: %s" % ip_addr)


def getCurrentAngle():
    try:
        ret = YanAPI.get_sensors_gyro()
        angle = ret['data']['gyro'][0]['euler-z']
        if DEBUG:
            print("读取当前角度: %.2f 度" % angle)
        return angle
    except Exception as e:
        print("获取角度失败: %s" % e)
        return 0.0


def get_target():
    print("正在获取目标角度，请保持机器人静止...")
    sleep(1)
    angle = 0
    for count in range(3):
        current = getCurrentAngle()
        angle += current
        print("采样 %d/3: %.2f 度" % (count + 1, current))
        sleep(0.2)
    angle = angle / 3
    print("目标角度: %.2f 度" % angle)
    return angle


def turn_left_mini(rep=1):
    print("左转 %d 次" % rep)
    YanAPI.sync_play_motion(name="新左转", repeat=rep)
    sleep(0.1)


def turn_right_mini(rep=1):
    print("右转 %d 次" % rep)
    YanAPI.sync_play_motion(name="新右转", repeat=rep)
    sleep(0.1)


def reset(rep=1):
    print("重置姿态 %d 次" % rep)


def walk_forward(steps=1):
    print("向前行走 %d 步" % steps)
    YanAPI.sync_play_motion("前进1步新3.0", repeat=steps)
    YanAPI.sync_play_motion("基础站立")
    sleep(0.5)


def angleFix(target, bias=10, max_attempts=7):
    print("开始角度校准，目标: %.2f 度，允许误差: %d 度" % (target, bias))
    attempts = 0
    flag_reset = 0
    target_normalized = target % 360
    while attempts < max_attempts:
        attempts += 1
        current_angle = getCurrentAngle()
        current_normalized = current_angle % 360
        angle_diff = current_normalized - target_normalized
        if angle_diff > 180:
            angle_diff -= 360
        elif angle_diff < -180:
            angle_diff += 360
        angle_diff_abs = abs(angle_diff)
        print("尝试 %d/%d: 当前角度 %.2f° (%.2f° 归一化), "
              "目标角度 %.2f° (%.2f° 归一化), 偏差: %.2f°" % (
                  attempts, max_attempts, current_angle, current_normalized,
                  target, target_normalized, angle_diff))
        if angle_diff_abs <= bias:
            print("角度校准完成，当前偏差: %.2f°" % angle_diff)
            return True
        if attempts == 1 and angle_diff_abs > 15:
            print("初始偏差较大，执行复位")
            reset()
            flag_reset = 1
            continue
        if angle_diff > 0:
            turn_right_mini()
            YanAPI.sync_play_motion("基础站立")
        else:
            turn_left_mini()
            YanAPI.sync_play_motion("基础站立")
        sleep(0.5)
    print("警告: 达到最大尝试次数 (%d)，角度校准未完成" % max_attempts)
    return False


def angleFix_1(target, bias=10, max_attempts=7):
    print("开始角度校准，目标: %.2f 度，允许误差: %d 度" % (target, bias))
    attempts = 0
    flag_reset = 0
    target_normalized = target % 360
    while attempts < max_attempts:
        attempts += 1
        current_angle = getCurrentAngle()
        current_normalized = current_angle % 360
        angle_diff = current_normalized - target_normalized
        if angle_diff > 180:
            angle_diff -= 360
        elif angle_diff < -180:
            angle_diff += 360
        angle_diff_abs = abs(angle_diff)
        print("尝试 %d/%d: 当前角度 %.2f° (%.2f° 归一化), "
              "目标角度 %.2f° (%.2f° 归一化), 偏差: %.2f°" % (
                  attempts, max_attempts, current_angle, current_normalized,
                  target, target_normalized, angle_diff))
        if angle_diff_abs <= bias:
            print("角度校准完成，当前偏差: %.2f°" % angle_diff)
            return True
        if attempts == 1 and angle_diff_abs > 15:
            print("初始偏差较大，执行复位")
            reset()
            flag_reset = 1
            continue
        if angle_diff > 0:
            YanAPI.sync_play_motion("抓取小右转3.1")
        else:
            YanAPI.sync_play_motion("抓取小左转3.1")
        sleep(0.5)


# ========== 颜色检测框选函数 ==========
def detect_and_draw_color(frame, lower, upper):
    hsv = cv2.cvtColor(frame, cv2.COLOR_BGR2HSV)
    mask = cv2.inRange(hsv, lower, upper)
    kernel = np.ones((5, 5), np.uint8)
    mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, kernel)
    contours_tuple = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
    if len(contours_tuple) == 2:
        contours, _ = contours_tuple
    else:
        _, contours, _ = contours_tuple
    if contours:
        largest_contour = max(contours, key=cv2.contourArea)
        area = cv2.contourArea(largest_contour)
        if area < 100:
            return frame, None
        x, y, w, h = cv2.boundingRect(largest_contour)
        M = cv2.moments(largest_contour)
        if M["m00"] != 0:
            cX = int(M["m10"] / M["m00"])
            cY = int(M["m01"] / M["m00"])
        else:
            cX, cY = x + w // 2, y + h // 2
        cv2.rectangle(frame, (x, y), (x + w, y + h), (0, 255, 0), 2)
        cv2.circle(frame, (cX, cY), 5, (0, 0, 255), -1)
        cv2.putText(frame, "({}, {})".format(cX, cY), (x, y - 10),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.5, (0, 255, 0), 2)
        return frame, (cX, cY)
    return frame, None


# ========== 线程版颜色框选（远程桌面可见，每轮都要显示） ==========
_color_detection_thread = None
_color_detection_running = False


def _color_detection_loop(lower, upper, window_name="Color Detection"):
    global _color_detection_running
    cap = cv2.VideoCapture(0)
    if not cap.isOpened():
        print("无法打开摄像头")
        _color_detection_running = False
        return
    cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*'MJPG'))
    cap.set(cv2.CAP_PROP_FRAME_WIDTH, 640)
    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
    while _color_detection_running:
        ret, frame = cap.read()
        if not ret:
            break
        result_frame, center = detect_and_draw_color(frame, lower, upper)
        cv2.imshow(window_name, result_frame)
        if cv2.waitKey(1) & 0xFF == ord('q'):
            break
    cap.release()
    cv2.destroyWindow(window_name)
    print("颜色框选线程已退出")


def start_color_box(lower, upper, window_name="Color Detection"):
    global _color_detection_thread, _color_detection_running
    _color_detection_running = True
    _color_detection_thread = threading.Thread(
        target=_color_detection_loop, args=(lower, upper, window_name))
    _color_detection_thread.daemon = True
    _color_detection_thread.start()
    print("颜色框选已启动: {}".format(window_name))


def stop_color_box():
    global _color_detection_running, _color_detection_thread
    _color_detection_running = False
    if _color_detection_thread is not None:
        _color_detection_thread.join(timeout=3)
        _color_detection_thread = None
    cv2.destroyAllWindows()
    print("颜色框选已关闭")


# ========== AprilTag 识别与距离修正 ==========
def get_april_info():
    try:
        ret = YanAPI.get_aprilTag_recognition_status()
        time.sleep(0.5)
        if not ret.get('data', {}).get('AprilTagStatus'):
            if DEBUG:
                print("未检测到 Tag")
            return None
        info = ret['data']['AprilTagStatus'][0]
        w = info["orientation-w"]
        x = info["orientation-x"]
        y = info["orientation-y"]
        z = info["orientation-z"]
        pitch = math.asin(2 * (w * y - z * x))
        tag = {
            'id': info['id'],
            'dis_forward': info["position-z"],
            'dis_horizon': info["position-x"],
            'angle_forward': math.degrees(math.atan(info["position-x"] / info["position-z"])) if info[
                                                                                                     "position-z"] != 0 else 0,
            'angle_horizon': math.degrees(pitch)
        }
        if DEBUG:
            print("Tag {}: 正向距离 {:.3f}m, 水平偏移 {:.3f}m".format(
                tag['id'], tag['dis_forward'], tag['dis_horizon']))
        return tag
    except Exception as e:
        print("获取 AprilTag 信息异常: {}".format(e))
        return None


def start_april_detect(tag_id=0, tag_size=0.05):
    tags = [{'id': tag_id, 'size': tag_size}]
    ret = YanAPI.start_aprilTag_recognition(tags, enableStream=False)
    if ret.get('code') != 0:
        print("启动识别失败: {}".format(ret))
        return False
    print("已启动 AprilTag 识别，ID = {}".format(tag_id))
    return True


def stop_april():
    ret = YanAPI.stop_aprilTag_recognition()
    print("停止 AprilTag 识别: {}".format(ret))
    return ret


def forward_distance_fix(lower=None, upper=None, region=None, max_attempts=20):
    """前后距离修正（只前进不后退），region='A'/'B' 用 REGION_RANGES"""
    if lower is None or upper is None:
        if region is None:
            region = TASK3_TARGET_REGION if TASK3_TARGET_REGION else 'A'
        lower, upper = REGION_RANGES[region]
        print("使用区域 {} 的距离区间: {:.2f}m ~ {:.2f}m".format(region, lower, upper))
    attempts = 0
    miss_count = 0
    while attempts < max_attempts:
        attempts += 1
        tag = get_april_info()
        if tag is None:
            miss_count += 1
            print("未检测到 Tag (连续 {} 次)，等待 1 秒...".format(miss_count))
            if miss_count >= 5:
                print("连续 5 次未检测到 Tag，执行角度修正")
                angleFix(target=getCurrentAngle(), bias=8)
                miss_count = 0
            time.sleep(1)
            continue
        miss_count = 0
        dist = tag['dis_forward']
        if dist > upper:
            print("距离 {:.3f}m > 上限 {:.3f}m，前进".format(dist, upper))
            walk_forward(1)
        elif dist >= lower:
            print("距离 {:.3f}m 已进入目标区间 [{:.3f}, {:.3f}]，修正完成".format(dist, lower, upper))
            return True
        else:
            print("距离 {:.3f}m 已小于下限 {:.3f}m，无需后退，修正完成".format(dist, lower))
            return True
        time.sleep(0.5)
    print("达到最大尝试次数，前进修正未完成")
    return False


# ========== 精确转向 ==========
def left_turn_90():
    print("\n===== 开始精确左转90度 =====")
    initial = getCurrentAngle()
    target01 = initial + 90
    print("初始角度: {:.2f}°, 目标角度: {:.2f}°".format(initial, target01))
    print("执行大幅左转（大左转1）...")
    YanAPI.sync_play_motion("大左转1")
    time.sleep(1)
    success = angleFix(target=target01, bias=8)
    if success:
        final = getCurrentAngle()
        print("左转成功，最终角度: {:.2f}°".format(final))
    else:
        print("左转失败")
    return success


def left_turn_88():
    print("\n===== 开始精确左转88度 =====")
    initial = getCurrentAngle()
    target01 = initial + 88
    print("初始角度: {:.2f}°, 目标角度: {:.2f}°".format(initial, target01))
    print("执行大幅抓取大左转（抓取大左转1.0）...")
    YanAPI.sync_play_motion("抓取大左转1.0")
    time.sleep(1)
    success = angleFix(target=target01, bias=3)
    if success:
        final = getCurrentAngle()
        print("左转成功，最终角度: {:.2f}°".format(final))
    else:
        print("左转失败")
    return success


# ========== 行走/台阶/跨栏（带角度校准） ==========
def exact_0(steps=1, angle_target=None):
    try:
        print("\n===== 开始单次行走校准任务 =====")
        if angle_target is None:
            angle_target = getCurrentAngle()
            print("使用当前角度作为目标: %.2f 度" % angle_target)
        time.sleep(0.5)
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact(steps=1, angle_target=None):
    try:
        print("\n===== 开始单次行走校准任务 =====")
        if angle_target is None:
            angle_target = getCurrentAngle()
            print("使用当前角度作为目标: %.2f 度" % angle_target)
        YanAPI.sync_play_motion("前进1步新3.0", repeat=steps)
        time.sleep(0.1)
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_1(steps=1, angle_target=None):  # 上台阶
    try:
        print("\n===== 开始上台阶+校准 =====")
        if angle_target is None:
            angle_target = getCurrentAngle()
            print("使用当前角度作为目标: %.2f 度" % angle_target)
        print(YanAPI.sync_play_motion("台阶9.0"))
        YanAPI.sync_play_motion("基础站立")
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_2(steps=1, angle_target=None):  # 跨栏
    try:
        print("\n===== 开始跨栏+校准 =====")
        if angle_target is None:
            angle_target = getCurrentAngle()
            print("使用当前角度作为目标: %.2f 度" % angle_target)
        print(YanAPI.sync_play_motion("跨栏3.0"))
        YanAPI.sync_play_motion("前进1步新3.0")
        YanAPI.sync_play_motion("基础站立")
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=6)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_3(steps=1, angle_target=None):
    try:
        if angle_target is None:
            angle_target = getCurrentAngle()
        print(YanAPI.sync_play_motion("前进1步新3.0"))
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_4(steps=1, angle_target=None):
    try:
        if angle_target is None:
            angle_target = getCurrentAngle()
        print(YanAPI.sync_play_motion("抓取前进1步3.3", repeat=steps))
        print("开始校准角度...")
        success = angleFix_1(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_5(steps=1, angle_target=None):
    try:
        if angle_target is None:
            angle_target = getCurrentAngle()
        print(YanAPI.sync_play_motion("前进1步新3.0", repeat=steps))
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_6(steps=1, angle_target=None):
    try:
        if angle_target is None:
            angle_target = getCurrentAngle()
        print(YanAPI.sync_play_motion("到A", repeat=steps))
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def exact_7(steps=1, angle_target=None):
    try:
        if angle_target is None:
            angle_target = getCurrentAngle()
        print(YanAPI.sync_play_motion("前进1步新3.0", repeat=8))
        print("开始校准角度...")
        success = angleFix(target=angle_target, bias=8)
        return (True, success)
    except Exception as e:
        print("发生异常: %s" % e)
        return (False, False)


def robot_asr():
    res = YanAPI.sync_do_voice_iat_value()
    return res


def robot_say(words="", inter=True):
    return YanAPI.sync_do_tts(words, interrupt=inter)


# 相机标定参数
KNOWN_WIDTH = 10.0
FOCAL_LENGTH = 800.0

# 全局状态标志
COLOR_DETECTION_FINISHED = False
APRIL_DETECTION_FINISHED = False
resX = 320
resY = 240
error = 0
x, y, r = 0, 0, 0
thread_flag = False
asr_color = "none"
tag_direction = 0
tag_hordis = 0
reset_flag = True
g_dir_scan = True
scan_flag = True
camera_thread = None

ip_addr = ip


# ============================================================
# [国赛] 语音播报（按评分表，任务三共播报3次）：
#   ① 任务二结束后 → 主流程直接 tts 第一轮目标
#   ② 放完第一个物块后 → main_put_* 里调用 announce_if_pending()
#     播报第二轮目标（在转向走向下一个高台之前触发）
#   ③ 两轮全部结束后 → 主流程 tts "任务三已完成"
# ============================================================
PENDING_ANNOUNCE = None


def announce_if_pending():
    """放完第一个物块后触发：播报挂起的第二轮目标（评分点②）"""
    global PENDING_ANNOUNCE
    if PENDING_ANNOUNCE:
        print("\n[播报②] {}".format(PENDING_ANNOUNCE))
        tts(PENDING_ANNOUNCE)
        PENDING_ANNOUNCE = None


# ============================================================
# 放置动作序列（省赛标定的 6 分支，已改为"纯动作"——播报统一由
# run_task3_round 外层控制，方便两轮串联复用）
# ============================================================
def main_put_ag():
    global INITIAL_ANGLE
    print("main_put_ag: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)    
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=2)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    time.sleep(0.5)
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标
    YanAPI.sync_play_motion("后退", repeat=1)
    time.sleep(0.5)
    left_turn_90()
    start_april_detect(tag_id=0)
    sleep(1)
    forward_distance_fix(region='B')
    stop_april()
    start_color_box(LOWER_GREEN, UPPER_GREEN)
    sleep(2)
    left_turn_90()
    start_color_box(LOWER_GREEN, UPPER_GREEN)   # 框绿色，想换颜色就换阈值
    YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
    YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
    YanAPI.sync_play_motion("小碎步", repeat=2)
    time.sleep(0.5)
    stop_color_box()


def main_put_ab():
    global INITIAL_ANGLE
    print("main_put_ab: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起前进", repeat=7)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=3)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标
    YanAPI.sync_play_motion("后退", repeat=1)
    time.sleep(0.5)
    left_turn_90()
    start_april_detect(tag_id=0)
    sleep(1)
    forward_distance_fix(region='B')
    stop_april()
    left_turn_90()
    start_color_box(LOWER_GREEN, UPPER_GREEN)   # 框绿色，想换颜色就换阈值
    YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
    YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
    YanAPI.sync_play_motion("小碎步", repeat=2)
    time.sleep(0.5)
    stop_color_box()


def main_put_ar():
    global INITIAL_ANGLE
    print("main_put_ar: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("后退", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=2)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标
    YanAPI.sync_play_motion("后退", repeat=1)
    time.sleep(0.5)
    left_turn_90()
    start_april_detect(tag_id=0)
    sleep(1)
    forward_distance_fix(region='B')
    stop_april()
    left_turn_90()
    start_color_box(LOWER_GREEN, UPPER_GREEN)   # 框绿色，想换颜色就换阈值
    YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
    YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
    YanAPI.sync_play_motion("小碎步", repeat=2)
    time.sleep(0.5)
    stop_color_box()

def main_put_bg():
    global INITIAL_ANGLE
    print("main_put_bg: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("后退", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=2)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标


def main_put_bb():
    global INITIAL_ANGLE
    print("main_put_bb: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=2)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标


def main_put_br():
    global INITIAL_ANGLE
    print("main_put_br: 初始角度 = {:.2f}°".format(INITIAL_ANGLE))
    YanAPI.sync_play_motion("举起后退1")
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("后退", repeat=3)
    time.sleep(0.5)
    YanAPI.sync_play_motion("后退一步", repeat=1)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起右转45", repeat=1)
    time.sleep(1)
    YanAPI.sync_play_motion("举起前进", repeat=2)
    time.sleep(0.5)
    YanAPI.sync_play_motion("举起小碎步", repeat=2)
    time.sleep(0.5)
    print("执行 '举起放下'")
    YanAPI.sync_play_motion("举起放下")
    announce_if_pending()   # 【评分点②】放完第一个物块后，播报第二轮目标


# ============================================================
# [国赛] 筐前 AprilTag 闭环居中（可选，标定 BASKET_DIST 后启用）
# 评分要求：置物筐前居中——正向 0~3cm，水平 ±3cm（每轮 5 分）
# ============================================================
def center_on_basket(color):
    global TAG_IDS, TARGET_DIST
    tag_id = BASKET_TAG[color]
    TAG_IDS = [tag_id]
    TARGET_DIST = [BASKET_DIST.get(color, 0.03)]
    print("\n===== 筐前居中校准（tag {}）=====".format(tag_id))
    start_april_detect(tag_id=tag_id)
    sleep(1)
    horizontal_fix_to_center(bias=0.03)      # 水平 ±3cm
    forward_distance_fix_to_target()          # 正向到标定距离
    stop_april()


# ============================================================
# [国赛] 任务三单轮执行（round_no=1 第一轮 / 2 第二轮）
# ============================================================
def run_task3_round(round_no, color, region):
    global TASK3_TARGET_COLOR, TASK3_TARGET_REGION, TAG_IDS, TARGET_DIST

    lower, upper = COLOR_RANGES[color]
    TASK3_TARGET_COLOR = color
    TASK3_TARGET_REGION = region

    # 每色对应的置物筐 tag（红1/绿2/蓝3）
    TAG_IDS = [BASKET_TAG[color]]

    if round_no == 1:
        # ================= 第一轮：从任务二结束位置出发（沿用省赛标定参数） =================
        if region == 'A' and color == 'green':
            TARGET_DIST = [0.17]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='A')
            stop_april()
            start_color_box(LOWER_GREEN, UPPER_GREEN)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
            YanAPI.sync_play_motion("小碎步", repeat=2)
            time.sleep(0.5)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('green')
            main_put_ag()

        elif region == 'A' and color == 'red':
            TARGET_DIST = [0.20]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='A')
            stop_april()
            start_color_box(LOWER_RED, UPPER_RED)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
            YanAPI.sync_play_motion("小碎步", repeat=2)
            time.sleep(0.5)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('red')
            main_put_ar()

        elif region == 'A' and color == 'blue':
            TARGET_DIST = [0.20]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='A')
            stop_april()
            start_color_box(LOWER_BLUE, UPPER_BLUE)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=2)
            YanAPI.sync_play_motion("小碎步", repeat=2)
            time.sleep(0.5)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('blue')
            main_put_ab()

        elif region == 'B' and color == 'green':
            TARGET_DIST = [0.17]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='B')
            stop_april()
            start_color_box(LOWER_GREEN, UPPER_GREEN)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("前进1步新3.0", repeat=3)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('green')
            main_put_bg()

        elif region == 'B' and color == 'red':
            TARGET_DIST = [0.20]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='B')
            stop_april()
            start_color_box(LOWER_RED, UPPER_RED)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("前进1步新3.0", repeat=3)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('red')
            main_put_br()

        elif region == 'B' and color == 'blue':
            TARGET_DIST = [0.20]
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(2)
            YanAPI.sync_play_motion("前进1步新3.0", repeat=5)
            sleep(1)
            start_april_detect(tag_id=0)
            sleep(1)
            forward_distance_fix(region='B')
            stop_april()
            start_color_box(LOWER_BLUE, UPPER_BLUE)
            sleep(2)
            left_turn_90()
            YanAPI.sync_play_motion("前进1步新3.0", repeat=3)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('blue')
            main_put_bb()

    else:
        # ================= 第二轮：机器人已停在 B 高台前 =================
        # 【修复说明】原来这里没有 round_no == 2 的分支，导致第二轮
        # 什么都不做就直接播报"任务三已完成"。
        # 第一轮 main_put_aX 的尾部动作（left_turn_90 → B区Tag修正 →
        # left_turn_90 → 抓取左平移5.0 → 前进3步）已经把机器人带到了
        # B 高台前的抓取起点，所以第二轮不需要再长距离行走，
        # 直接衔接"抓取 + 投放"动作序列即可。
        #
        # TODO(标定): 若机器人停在 B 高台前的站位与抓取点有偏差
        # （转向/横向/步数），在下面各分支 main_put_bX 调用之前
        # 补充微调动作，例如：
        #   YanAPI.sync_play_motion("抓取左平移5.0", repeat=1)
        #   YanAPI.sync_play_motion("前进1步新3.0", repeat=1)
        print("\n[第二轮] 机器人已在 B 高台前，直接衔接抓取+投放动作")

        if region == 'B' and color == 'green':
            TARGET_DIST = [0.17]
            start_color_box(LOWER_GREEN, UPPER_GREEN)
            sleep(2)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('green')
            main_put_bg()

        elif region == 'B' and color == 'red':
            TARGET_DIST = [0.20]
            start_color_box(LOWER_RED, UPPER_RED)
            sleep(2)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('red')
            main_put_br()

        elif region == 'B' and color == 'blue':
            TARGET_DIST = [0.20]
            start_color_box(LOWER_BLUE, UPPER_BLUE)
            sleep(2)
            stop_color_box()
            if USE_BASKET_CENTERING:
                center_on_basket('blue')
            main_put_bb()

        elif region == 'A':
            # 第二轮仍去 A 区：机器人当前停在 B 高台前，需要先回到 A 高台。
            # TODO(标定): 从 B 高台前返回 A 高台前的步数/转向/平移需要
            # 现场标定，下面只给出框架提示，暂不执行任何动作。
            # 【注意】目前第一轮 main_put_aX 的尾部固定走到 B 高台前，
            #        若比赛第二轮是 A 区，还需要把尾部改成按第二轮区域走。
            print("[警告] 第二轮 A 区路径未标定（当前停在 B 高台前），"
                  "请先现场标定从 B 高台返回 A 高台的路径！")


# ============================================================
# 主流程
# ============================================================
if __name__ == '__main__':
    # ================= 运行模式选择 =================
    # MODE = "input"   → 终端输入指令（调试/训练用，输入如"蓝色a 红色b"）
    # MODE = "car"     → 等待车型机器人传递指令（正式比赛用）
    MODE = "input"  # <-- 比赛时改成 "car"

    if MODE == "car":
        # 启动 TCP 服务，等待车型机器人连入
        start_cmd_server()
        # 预填指令队列（车型还没连上来时先用默认值占位，会被覆盖）
        round_cmds = None
    else:
        # 弹出指令输入框，用户手动输入两轮指令
        round_cmds = input_commands()

    # ================= 任务二：障碍跨越（国赛与省赛相同，25分） =================
    YanAPI.sync_play_motion("基础站立")
    time.sleep(0.1)
    face_detected_count = 0  # 人脸累计识别次数（评分：每播报一次姓名 2 分，共 6 分）
    while face_detected_count < 3:
        sleep(0.1)
        print("开始识别...")
        name = face_recognition()
        if name != 'none':
            tts("识别到{}".format(name if name != 'none' else '未知人员'))
            face_detected_count += 1
            print("识别到 {} 次人脸".format(face_detected_count))
        else:
            print("未检测到")

    print("达到3次，执行程序")
    tts("3次，执行程序")
    angle_target = get_target()
    INITIAL_ANGLE = angle_target
    YanAPI.sync_play_motion("前进1步新3.0", repeat=6)
    exact_1(steps=1, angle_target=angle_target)  # 上台阶
    time.sleep(2)  # 【国赛判据】双脚在台阶上停留 2 秒以上不摔倒（每上一层加分：一层3/两层6/两层下一层9）
    YanAPI.sync_play_motion("前进1步新3.0", repeat=3)
    exact_2(steps=1, angle_target=angle_target)  # 跨栏（6分，位置由任务卡指定）
    YanAPI.sync_play_motion("抓取左平移4.0", repeat=1)
    YanAPI.sync_play_motion("基础站立", repeat=1)
    tts("任务二已完成")  # （1分，措辞按规程原文）

    # ================= 任务三：物品分拣（国赛 40 分，两轮） =================
    # 规则：分拣信息由车型机器人传递（不能用语音/TTS 获取）
    # 播报（评分表要求，共3次）：
    #   ① 任务二结束后："我要去N号存储区，分拣M色块"（第一轮目标）
    #   ② 放完第一个物块后："我要去N号存储区，分拣M色块"（第二轮目标）
    #   ③ 两轮全部结束后："任务三已完成"

    # ---- 先收集两轮指令 ----
    round_cmds_final = []
    if MODE == "input" and round_cmds:
        round_cmds_final = round_cmds
    else:
        # 车型通信模式：连续取两条指令
        for _ in (1, 2):
            cmd = wait_car_command()
            color, region = normalize_cmd(cmd)
            round_cmds_final.append((color, region))

    c1, r1 = round_cmds_final[0]
    c2, r2 = round_cmds_final[1]

    # ---- 播报①：任务二结束后，播报第一轮目标（评分点）----
    announce1 = "我要去{}号存储区，分拣{}色块".format(r1, COLOR_CN[c1])
    print("\n[播报①] {}".format(announce1))
    tts(announce1)

    # ---- 播报②：放完第一个物块后播报第二轮目标（评分点）----
    # 预先挂起，由 main_put_* 放完第一个物块后调用 announce_if_pending() 触发
    PENDING_ANNOUNCE = "我要去{}号存储区，分拣{}色块".format(r2, COLOR_CN[c2])
    print("[预挂播报②] {}".format(PENDING_ANNOUNCE))

    # ---- 逐轮执行 ----
    for round_no in (1, 2):
        color, region = round_cmds_final[round_no - 1]
        print("\n===== 任务三 第 {} 轮：颜色={}，存储区={} =====".format(round_no, color, region))
        run_task3_round(round_no, color, region)

    tts("任务三已完成")  # （1分，两轮全部完成后播报）
    print("任务三全部完成，程序结束")
