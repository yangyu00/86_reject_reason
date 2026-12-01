import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import prompts
from tools.model_conn import inner_model_api, async_process_queries
from tools.utils import json_output_format

all_prompts_dict = prompts.all_prompts_dict


async def retarget_labels(input_label_list, prior_labels):
    serial_and_labels_list_str = '\n'.join([f"{i + 1}. {label_name}" for i, label_name in enumerate(prior_labels)])
    input_content_list = [all_prompts_dict["label_retarget"][1](serial_and_labels_list_str, input_label)
                          for input_label in input_label_list]

    labels_index_results = await async_process_queries(inner_model_api,
                                                       all_prompts_dict["label_retarget"][0](),
                                                       input_content_list)

    label_results = []
    for i, one_result in enumerate(labels_index_results):
        extract_result = json_output_format(one_result)
        tmp_result = extract_result if isinstance(extract_result, dict) else {'label_idx': '0'}
        label_result = tmp_result.get("label_idx", "0")
        try:
            label_result = prior_labels[int(label_result)-1]
        except:
            label_result = input_label_list[i]

        label_results.append(label_result)

    return label_results
