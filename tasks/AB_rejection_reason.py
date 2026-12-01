import asyncio
import json
import os
import sys
from datetime import datetime

import pandas as pd

from tools.sql_conf import save_result

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import prompts
from tools.model_conn import inner_model_api, async_process_queries
from tools.utils import json_output_format, async_error_handler
from tools.de_phone import de_phone
from tasks.retarget_labels import retarget_labels
from config import INPUT_PREFIX, OUTPUT_PREFIX_CSV, OUTPUT_PREFIX_TXT, LOCAL_INPUT_DIR, LOCAL_OUTPUT_DIR

all_prompts_dict = prompts.all_prompts_dict
MAX_TN = 8


async def cyc_induction(input_ndjson, output_fn):
    model_api = inner_model_api
    all_opts_p2 = []
    with open(input_ndjson, "r", encoding="utf-8") as f:
        for one_line in f.readlines():
            try:
                if one_line.strip():
                    all_opts_p2.append(json.loads(one_line))
            except:
                continue

    # 每次读取 max_read 个json，防止超出模型最大上下文长度
    max_read = 10
    switch_num = len(all_opts_p2)
    while len(all_opts_p2) > 1:
        # 模型最大并发调用量
        max_tasks_num = MAX_TN
        await asyncio.sleep(30)
        input_content_list = []
        for i in range(0, len(all_opts_p2), max_read):
            end_num = min(switch_num, i + max_read)
            part_opt_list = []
            for one_opt_dict in all_opts_p2[i:end_num]:
                part_opt_list.extend(list(one_opt_dict.values()))

            # 得到 max_read 条优化列表的待输入字符表示
            part_opt_list_str = '\n-----------\n'.join([f"{one_reason}"
                                             for i, one_reason in enumerate(part_opt_list)])

            input_content_list.append(all_prompts_dict["AB_product_opt_sum"][1](part_opt_list_str))
            if max_tasks_num > 0 and end_num != switch_num:
                max_tasks_num -= 1
                continue

            try:
                ai_result = await async_process_queries(model_api,
                                                        all_prompts_dict["AB_product_opt_sum"][0](),
                                                        input_content_list)
            except:
                print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
                      f"归纳总结中，大模型报错", flush=True)
                ai_result = [""]

            for one_ai_result in ai_result:
                all_opts_p2.append({"ai_result": one_ai_result})

            if end_num == switch_num:
                all_opts_p2 = all_opts_p2[switch_num:]
                switch_num = len(all_opts_p2)
                break

            max_tasks_num = MAX_TN
            input_content_list = []

    with open(output_fn, 'a', encoding="utf-8") as f:
        if all_opts_p2:
            f.write(f"{all_opts_p2[0]['ai_result']}")


@async_error_handler(on_error=None)
async def ab_rejection_reason(file_inner_time_str):
    model_api = inner_model_api
    input_fn = os.path.join(LOCAL_INPUT_DIR, f"{INPUT_PREFIX}{file_inner_time_str}.csv")
    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
          f"文件 {input_fn} 解析中...", flush=True)

    # 第一阶段，单条对话分析
    # 1. 创建输出csv文件，并设置标题头
    csv_output_path = os.path.join(LOCAL_OUTPUT_DIR, f"{OUTPUT_PREFIX_CSV}{file_inner_time_str}.csv")

    df = pd.DataFrame(columns=["用户对话", "客服对话", "分析过程", "拒绝原因", "业务类型"])
    df.to_csv(csv_output_path, index=False, sep='\t')

    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
          f"单条对话分析中...，输出至 {csv_output_path}", flush=True)

    # 读取“客运对话文件”，共4列，第一列为电话号，第二列未用户对话文本，第三列为客服对话文本，第四列为业务类型，每次读取12行
    # 并统计业务类型
    business_types = set()

    for df_input in pd.read_csv(input_fn, chunksize=12, header=None, usecols=[0, 1, 2, 3], sep="\t"):
        await asyncio.sleep(30)
        seat_text_list = []
        user_text_list = []
        business_type_list = []
        # row[0] 为 index 序号
        for row in df_input.itertuples():
            user_text_list.append(row[2])
            seat_text_list.append(row[3])
            business_type_list.append(row[4])
            business_types.add(row[4].strip())

        # 意图标签识别
        input_content_list = [all_prompts_dict["AB_rejection_reason"][1](seat_text, user_text)
                              for user_text, seat_text in zip(user_text_list, seat_text_list)]

        ret_results = await async_process_queries(model_api,
                                                  all_prompts_dict["AB_rejection_reason"][0](),
                                                  input_content_list)

        # 对大模型返回结果进行处理
        label_results = []
        analyse_results = []
        for one_result in ret_results:
            extract_result = json_output_format(one_result)
            tmp_result = extract_result if isinstance(extract_result, dict) else {'reject_reason': '短秒挂机',
                                                                                  "analytical_process": ''}
            label_result = tmp_result.get("reject_reason", "短秒挂机")
            analyse_result = tmp_result.get("analytical_process", "")
            label_results.append(label_result)
            analyse_results.append(analyse_result)

        # 标签重定位
        LABELS = all_prompts_dict["AB_rejection_reason"][2]("LABELS")
        label_results = await retarget_labels(label_results, LABELS)

        # 写入output.csv文件
        seat_text_list = [de_phone(seat_text) for seat_text in seat_text_list]
        user_text_list = [de_phone(user_text) for user_text in user_text_list]

        df_output = pd.DataFrame()
        df_output.insert(0, "用户对话", pd.Series(user_text_list))
        df_output.insert(1, "客服对话", pd.Series(seat_text_list))
        df_output.insert(2, "分析过程", pd.Series(analyse_results))
        df_output.insert(3, "拒绝原因", pd.Series(label_results))
        df_output.insert(4, "业务类型", pd.Series(business_type_list))
        df_output.to_csv(csv_output_path, mode='a', header=False, index=False, sep='\t')

    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
          f"单条对话分析完毕，已生成 {csv_output_path} 文件", flush=True)

    # 第二阶段，按照不同业务，输出汇总统计结果 和 优化建议
    if business_types:
        business_types = {"模组升档", "宽带新装", "修复", "宽带提速", "FTTR"} & business_types
    else:
        business_types = {"模组升档", "宽带新装", "修复", "宽带提速", "FTTR"}

    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
          f"共有{len(business_types)}种业务类型，分别是: {business_types}", flush=True)

    df = pd.read_csv(csv_output_path, sep='\t')
    for one_business_type in business_types:
        await asyncio.sleep(1)
        now = datetime.now()
        txt_inner_time_str = f"{file_inner_time_str[:-6]}{now.hour:02d}{now.minute:02d}{now.second:02d}"
        txt_output_path = os.path.join(LOCAL_OUTPUT_DIR, f"{OUTPUT_PREFIX_TXT}{txt_inner_time_str}.txt")
        ndjson_output_path = os.path.join(LOCAL_OUTPUT_DIR, f"MIDDLE_{txt_inner_time_str}.ndjson")

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"开始进行 {one_business_type} 业务解析，文件输出至 {txt_output_path}", flush=True)

        data = df[df['业务类型'] == one_business_type]

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f" {one_business_type} 业务共 {len(data)} 条", flush=True)

        proportion = (data['拒绝原因'].value_counts() / data.shape[0]).apply(lambda x: format(x, '.2%'))
        with open(txt_output_path, "w", encoding="utf-8") as f:
            for label_key, percent_value in proportion.to_dict().items():
                f.write(f"{label_key:<60} {percent_value:^40}\n")

            f.write("\n\n")
            f.write("="*80)
            f.write("\n\n")

        # 优化建议
        max_tasks_num = MAX_TN
        input_content_list = []
        chunk_size = 100
        for start in range(0, len(data), chunk_size):
            await asyncio.sleep(30)
            end = min(start + chunk_size, len(data))
            df_input = data.iloc[start:end]

            analyse_list = []
            reject_reason_list = []

            input_str = ""
            for idx_row, row in enumerate(df_input.itertuples()):
                input_str += f"{idx_row+1}. {row[4]}: {row[3]}\n"
                analyse_list.append(row[3])
                reject_reason_list.append(row[4])

            input_content_list.append(all_prompts_dict["AB_product_opt_part"][1](input_str))
            if max_tasks_num > 1:
                max_tasks_num -= 1
                continue

            ai_result = await async_process_queries(model_api,
                                                    all_prompts_dict["AB_product_opt_part"][0](),
                                                    input_content_list)

            # 统计结果以ndjson形式写入.ndjson中
            with open(ndjson_output_path, 'a', encoding="utf-8") as f:
                for one_ai_result in ai_result:
                    f.write(json.dumps({"ai_result": one_ai_result}, ensure_ascii=False))
                    f.write("\n")

            max_tasks_num = MAX_TN
            input_content_list = []

        if input_content_list:
            ai_result = await async_process_queries(model_api,
                                                    all_prompts_dict["AB_product_opt_part"][0](),
                                                    input_content_list)

            # 统计结果以ndjson形式写入.ndjson中
            with open(ndjson_output_path, 'a', encoding="utf-8") as f:
                for one_ai_result in ai_result:
                    f.write(json.dumps({"ai_result": one_ai_result}, ensure_ascii=False))
                    f.write("\n")

        await cyc_induction(ndjson_output_path, txt_output_path)

        with open(txt_output_path, "r", encoding="utf-8") as file:
            all_txt_content = file.read()

        with open(txt_output_path, "w", encoding="utf-8") as file:
            file.write(f"{file_inner_time_str[:-6]}\t{one_business_type}\t{all_txt_content}")

        print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
              f"已生成 {one_business_type} 业务的统计及优化建议 {txt_output_path} 文件", flush=True)

        # 存入mysql数据库
        insert_data = (file_inner_time_str[:-6], one_business_type, len(data), all_txt_content)
        save_result(insert_data)

    print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} "
          f"去除 {csv_output_path} 文件的header行", flush=True)
    df = pd.read_csv(csv_output_path, skiprows=1, header=None, sep='\t')
    df.to_csv(csv_output_path, index=False, header=False, sep='\t')


if __name__ == "__main__":
    asyncio.run(ab_rejection_reason("20251009000000"))
