import os
import sys
from datetime import datetime

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import aiohttp
import traceback
import asyncio
from typing import Callable, List
from config import MODEL_NAME, MODEL_KEY, BASE_URL


async def inner_model_api(sys_content: str, user_content: str):
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {MODEL_KEY}"
    }
    post_data = {
        "model": MODEL_NAME,
        "messages": [
            {"role": "system", "content": sys_content},
            {"role": "user", "content": user_content}
        ],
        "temperature": 0
    }

    conn = aiohttp.TCPConnector(verify_ssl=False)
    async with aiohttp.ClientSession(connector=conn) as client:
        try:
            async with client.post(BASE_URL, json=post_data, headers=headers) as response:
                res_data = await response.json()
                res_data = res_data['choices'][0]['message']['content']
                print(res_data)

        except asyncio.TimeoutError:
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"TimeoutError", flush=True)
            return ""
        except KeyError:
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"KeyError, 此时sys_content: {sys_content} "
                  f"此时user_content: {user_content} "
                  f"res_data: {res_data} ", flush=True)
            return ""
        except Exception as e:
            print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                  f"大模型报错: {e}", flush=True)
            traceback.print_exc()
            return ""

    return res_data


async def async_process_queries(model_api: Callable, sys_content: str, user_contents: List[str]):
    results = await asyncio.gather(*(model_api(sys_content, user_content) for user_content in user_contents))
    return results

if __name__ == '__main__':
    asyncio.run(inner_model_api("你是一名天气预报员", "今天天气怎么样"))
    ...
