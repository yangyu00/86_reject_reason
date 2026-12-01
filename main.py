# -*- coding: utf-8 -*-
import gc
import os
import traceback
from datetime import datetime, timedelta

import paramiko

from tasks.AB_rejection_reason import ab_rejection_reason
import asyncio
from config import (UPDATE_HOUR, sftp_config, INPUT_PREFIX,
                    LOCAL_INPUT_DIR, LOCAL_OUTPUT_DIR,
                    OUTPUT_PREFIX_CSV, OUTPUT_PREFIX_TXT,
                    REMOTE_OUTPUT_DIR, REMOTE_INPUT_DIR)

tasks = set()
file_inner_time_str = ""
file_main_suffix = "csv"


def sftp_put(task):
    try:
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(sftp_config['HOSTNAME'],
                    sftp_config['PORT'],
                    sftp_config['USERNAME'],
                    sftp_config['PASSWORD'])
        sftp = ssh.open_sftp()
        local_csv_output_path = os.path.join(LOCAL_OUTPUT_DIR, f"{OUTPUT_PREFIX_CSV}{file_inner_time_str}.csv")
        remote_csv_output_path = os.path.join(REMOTE_OUTPUT_DIR, f"{OUTPUT_PREFIX_CSV}{file_inner_time_str}.csv")

        local_txt_output_paths = []
        remote_txt_output_paths = []
        pattern_str = f"{OUTPUT_PREFIX_TXT}{file_inner_time_str}"[:-6]
        for root, _, files in os.walk(LOCAL_OUTPUT_DIR):
            for file in files:
                if file.endswith(".txt") and pattern_str in file:
                    local_txt_output_paths.append(os.path.join(root, file))
                    remote_txt_output_paths.append(os.path.join(REMOTE_OUTPUT_DIR, file))

        if os.path.exists(local_csv_output_path):
            sftp.put(local_csv_output_path, remote_csv_output_path)
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"传输 {local_csv_output_path} 完成")

        for local_txt_output_path, remote_txt_output_path in zip(local_txt_output_paths, remote_txt_output_paths):
            if os.path.exists(local_txt_output_path):
                sftp.put(local_txt_output_path, remote_txt_output_path)
                print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                      f"传输 {local_txt_output_path} 完成")
    except Exception as e:
        exc = traceback.format_exc()
        print(f'ERROR:: {e}\n' + exc, flush=True)
    finally:
        if 'sftp' in locals():
            sftp.close()
        if 'ssh' in locals():
            ssh.close()

        gc.collect()


async def sftp_get(signal_handle_event):
    """每天固定时间激活，并尝试拉取远端文件"""
    await asyncio.sleep(3)
    while True:
        now = datetime.now()
        global file_inner_time_str
        file_inner_time_str = f"{now.year}{now.month:02d}{now.day:02d}000000"
        file_full_name = f"{INPUT_PREFIX}{file_inner_time_str}.{file_main_suffix}"
        remote_avl_path = os.path.join(REMOTE_INPUT_DIR, file_full_name)
        local_avl_path = os.path.join(LOCAL_INPUT_DIR, file_full_name)

        # 计算阻塞时间
        target_time = now.replace(hour=UPDATE_HOUR, minute=0, second=0, microsecond=0)
        if now < target_time:
            wait_seconds = (target_time - now).total_seconds()
            print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} 早于 {target_time.strftime('%Y-%m-%d %H:%M:%S')}, "
                  f"sftp_get将休眠 {wait_seconds}秒")
            await asyncio.sleep(wait_seconds)
            continue

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"sftp_get任务激活中...")

        # 如果本地不存在待处理文件，或待处理文件为空文件
        if not os.path.exists(local_avl_path) or os.path.getsize(local_avl_path) == 0:
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"待处理文件未存在本地，尝试从远端拉取文件，远端文件路径: {remote_avl_path}")
            # 第一步，使用sftp拉取文件到本地
            try:
                ssh = paramiko.SSHClient()
                ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                ssh.connect(sftp_config['HOSTNAME'],
                            sftp_config['PORT'],
                            sftp_config['USERNAME'],
                            sftp_config['PASSWORD'])
                sftp = ssh.open_sftp()
                sftp.stat(remote_avl_path) # 如果远端文件不存在，raise IOError, 跳过下面的get方法
                sftp.get(remote_avl_path, local_avl_path)  # get方法在远端文件不存在或下载失败时，会报错，但仍会在本地生成空文件
            except IOError as io_error:
                print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                      f"ERROR:: 连接失败或远端目标文件不存在 {io_error}", flush=True)
            except Exception as e:
                exc = traceback.format_exc()
                print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                      f"ERROR:: {e}\n" + exc, flush=True)
            finally:
                if 'sftp' in locals():
                    sftp.close()
                if 'ssh' in locals():
                    ssh.close()

        if not os.path.exists(local_avl_path) or os.path.getsize(local_avl_path) == 0:
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"文件拉取失败，等待10分钟后重试...", flush=True)
            await asyncio.sleep(600)
            continue

        # 如果本地存在待处理文件
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"现本地存在待处理文件，本地文件路径: {local_avl_path}")

        # 给handle_task发送信号
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"向handle_task发送信号")
        signal_handle_event.set()

        # 计算阻塞时间
        target_time = now.replace(hour=UPDATE_HOUR, minute=0, second=0, microsecond=0) + timedelta(
            days=1)
        delta = (target_time - now).total_seconds()

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"sftp_get预计休眠 {delta} 秒，等待明日数据")

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"sftp_get任务休眠中... ")
        await asyncio.sleep(delta)


async def handle_task(signal_handle_event):
    while True:
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"handle_task等待激活信号...", flush=True)
        await signal_handle_event.wait()  # 等待信号
        signal_handle_event.clear()  # 重置事件

        await asyncio.sleep(3)
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"handle_task已激活，添加拒绝原因解析任务，开始解析今日数据", flush=True)

        task = asyncio.create_task(ab_rejection_reason(file_inner_time_str))
        tasks.add(task)
        task.add_done_callback(sftp_put)
        task.add_done_callback(tasks.discard)

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"tasks列表中共有 {len(tasks)} 个待处理任务")


async def main():
    signal_handle_event = asyncio.Event()
    await asyncio.gather(
        sftp_get(signal_handle_event),
        handle_task(signal_handle_event)
    )


if __name__ == "__main__":
    try:
        os.makedirs(LOCAL_INPUT_DIR, exist_ok=True)
        os.makedirs(LOCAL_OUTPUT_DIR, exist_ok=True)
    except OSError as error:
        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} 创建目录时出错: {error}")

    asyncio.run(main())

