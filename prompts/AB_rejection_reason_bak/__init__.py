import os
from tools.utils import abs_import
import prompts

this_pkg_path = os.path.dirname(os.path.abspath(__file__))
this_module_name = os.path.basename(this_pkg_path)
this_module_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "prompt.py")
this_module = abs_import(this_module_name, this_module_path)


def get_sys_prompt():
    return this_module.sys_prompt


def get_user_prompt(seat_text, user_text):
    return this_module.user_prompt_template.substitute({'seat_text': seat_text, 'user_text': user_text})


def get_spec_info(spec_key_name):
    return this_module.__dict__[spec_key_name]


prompts.all_prompts_dict[this_module_name] = (get_sys_prompt, get_user_prompt, get_spec_info)
