"""模型输出格式容错回归：复现线上「parsed_keys=[] parsed='{}'」的畸形返回。

线上日志里的 raw 是：
{
 "label_idx": 26,
 "analytical_process": 客户在对话中明确表示"不需要"，……因此选择标准标签
中的"第26项 表示不需要副卡"。
}
字符串值没加外层引号、值内含未转义双引号且跨行，旧解析链路全部失败，
`_valid_single` 判否后触发 3 次模型重试 + 补跑，形成「频繁出现格式约定」告警。
"""

from __future__ import annotations

import unittest

from reject_reason.infra.model_client import ModelClient, RetryableModelError
from reject_reason.services.analyzer import _valid_single
from reject_reason.utils.text import parse_model_json, try_parse_model_json

# 按线上 WARNING 的 raw 原样还原（repr 中的 \n 已还原为真实换行）
LOG_RAW = (
    '{\n "label_idx": 26, \n "analytical_process": '
    '客户在对话中明确表示"不需要"，并且提到"已经有手机号"，'
    '表明客户对推销的副卡没有需求，因此选择标准标签\n'
    '中的"第26项 表示不需要副卡"。\n}\n'
)


class MalformedOutputTest(unittest.TestCase):
    def test_log_raw_repairs_to_full_object(self):
        parsed = parse_model_json(LOG_RAW)
        self.assertEqual(parsed.get("label_idx"), 26)  # 仍是数字，不是字符串
        process = str(parsed.get("analytical_process") or "")
        self.assertIn('"不需要"', process)
        self.assertIn("第26项 表示不需要副卡", process)
        self.assertIn("\n", process)  # 跨行文本完整保留

    def test_log_raw_passes_stage1_validation(self):
        self.assertTrue(_valid_single(LOG_RAW))

    def test_response_content_accepts_log_raw_without_retry(self):
        data = {"choices": [{"message": {"content": LOG_RAW}}]}
        content = ModelClient._response_content(
            data, "AB_rejection_reason", "<body>", _valid_single
        )
        self.assertEqual(content, LOG_RAW)
        # 校验侧与业务侧共用同一解析链路，结果必须一致
        self.assertEqual(parse_model_json(content), parse_model_json(LOG_RAW))

    def test_quoted_value_with_unescaped_inner_quotes(self):
        raw = (
            '{"label_idx": 5, "analytical_process": '
            '"客户说"还想要用以前业务"，所以选 5。"}'
        )
        parsed = parse_model_json(raw)
        self.assertEqual(parsed.get("label_idx"), 5)
        self.assertIn('"还想要用以前业务"', str(parsed.get("analytical_process")))

    def test_chinese_punctuation_is_normalized(self):
        raw = '{\n "label_idx"：26，\n "analytical_process"：“客户表示不需要副卡”\n}'
        parsed = parse_model_json(raw)
        self.assertEqual(parsed.get("label_idx"), 26)
        self.assertIn("不需要副卡", str(parsed.get("analytical_process")))

    def test_plain_json_markdown_and_think_prefix_are_unchanged(self):
        expected = {"label_idx": 3, "analytical_process": "价格太贵"}
        for raw in (
            '{"label_idx": 3, "analytical_process": "价格太贵"}',
            '```json\n{"label_idx": 3, "analytical_process": "价格太贵"}\n```',
            '<think>先判断一下</think>{"label_idx": 3, "analytical_process": "价格太贵"}',
        ):
            self.assertEqual(parse_model_json(raw), expected)

    def test_garbage_returns_empty_with_diagnostic(self):
        parsed, err = try_parse_model_json("模型拒绝回答，没有任何 JSON")
        self.assertEqual(parsed, {})
        self.assertTrue(err)

    def test_valid_json_without_required_fields_still_rejected(self):
        raw = '{"foo": "bar"}'
        self.assertFalse(_valid_single(raw))
        data = {"choices": [{"message": {"content": raw}}]}
        with self.assertRaises(RetryableModelError):
            ModelClient._response_content(
                data, "AB_rejection_reason", "<body>", _valid_single
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
