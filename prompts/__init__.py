import os
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)))


class AllPromptsDict(dict):
    _instance = None

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(AllPromptsDict, cls).__new__(cls)
        return cls._instance


all_prompts_dict = AllPromptsDict()

from prompts import AB_rejection_reason
from prompts import AB_product_opt_part
from prompts import AB_product_opt_sum
from prompts import label_retarget
