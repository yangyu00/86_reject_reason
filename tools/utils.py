import asyncio
import functools
import importlib
import re
import json
import traceback
from datetime import datetime

import pandas as pd
from typing import Union, Callable, List


def de_think(ori_input: str) -> str:
    return re.sub(r'<think>[\s\S]*?</think>', '', ori_input)


def load_json(ori_input: str) -> Union[dict, str]:
    json_content = None
    if "```json" in ori_input:
        pattern = r'```json\s*([\s\S]*?)\s*```'
        match = re.search(pattern, ori_input, re.DOTALL)
        if match:
            json_content = match.group(1)

    if json_content is None and "{" in ori_input and "}" in ori_input:
        pattern = r'\{.*?\}'
        match: re.Match = re.search(pattern, ori_input, re.DOTALL)
        if match:
            json_content = match.group()
    else:
        json_content = ""

    retry_times = 3
    while retry_times > 0:
        if retry_times == 3:
            try:
                json_res = json.loads(json_content)
                return json_res
            except:
                continue
            finally:
                retry_times -= 1

        if retry_times == 2:
            try:
                json_content = (json_content.replace('“', '"')
                                .replace('”', '"')
                                .replace('：', ':'))

                json_res = json.loads(json_content)
                return json_res
            except:
                continue
            finally:
                retry_times -= 1

        if retry_times == 1:
            try:
                json_content = (json_content.replace('“', '"')
                                .replace('”', '"')
                                .replace('：', ':'))

                pattern = r':\s*"(.*)"\s*(?=,|\n)'
                json_content = re.sub(pattern, lambda matched: matched.group(1).replace('"', ''), json_content)
                json_res = json.loads(json_content)
                return json_res
            except:
                continue
            finally:
                retry_times -= 1
    print(f"无法解析的数据: {ori_input}")
    return ""


def json_output_format(ori_input: str) -> dict:
    return load_json(de_think(ori_input))


def extract_useful_info(useful_keys, *multi_jsons):
    """

    :param useful_keys: 列表，指定需要提取的字段，列表中元素可以是str or dict, 注：dict为更改输出名称的映射
    :param multi_jsons: 列表，所有数据源，列表中元素可以是json字符串 or dict
    :return:
    """
    useful_info = {}
    all_info = {}
    for one_multi_dict in multi_jsons:
        if isinstance(one_multi_dict, str):
            one_valid_json = json_output_format(one_multi_dict)
            if isinstance(one_valid_json, dict):
                all_info.update(one_valid_json)
        elif isinstance(one_multi_dict, dict):
            all_info.update(one_multi_dict)

    for key in useful_keys:
        if isinstance(key, str):
            if key in all_info and all_info[key]:
                useful_info[key] = all_info[key]
            else:
                useful_info[key] = ""
        elif isinstance(key, dict) and len(key) == 1:
            ori_key_name, update_key_name = list(key.items())[0]
            if ori_key_name in all_info and all_info[ori_key_name]:
                useful_info[update_key_name] = all_info[ori_key_name]
            else:
                useful_info[update_key_name] = ""
    return useful_info


def abs_import(this_module_name, this_module_path):
    spec = importlib.util.spec_from_file_location(this_module_name, this_module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def async_error_handler(on_error=None):
    """
    带自定义错误处理的装饰器
    :param on_error: 错误处理回调函数，接收异常对象作为参数
    """
    def decorator(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                      f"{func.__name__} 执行出错: {str(e)}", flush=True)
                traceback.print_exc()
                if on_error:
                    await on_error(e)
                return None
        return wrapper
    return decorator
