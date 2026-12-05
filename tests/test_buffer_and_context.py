"""两项新约束的离线回归（不连 SFTP / 模型 / 外部数据库）。

1. 阶段一「缓冲时间」：截止是绝对时刻「下一个触发点 - 缓冲」，不是从启动
   时刻加 20 小时；旧键 RR_STAGE1_DEADLINE_HOURS 自动按 24h 周期换算。
2. 模型单次输入硬上限：动态装桶的有效窗口取
   min(context_window, max_input_tokens)，且下限保护不得反超硬顶；
   分段 / 归纳实际发出的 prompt 粗估不得超限。
"""

from __future__ import annotations

import unittest
from dataclasses import replace
from datetime import datetime, timedelta

from reject_reason.prompts import PRODUCT_OPT_PART_PROMPT, REJECTION_REASON_PROMPT
from reject_reason.services.analyzer import DialogueAnalyzer
from reject_reason.services.summarizer import BusinessSummarizer
from reject_reason.services.token_budget import (
    TokenBudget,
    pack_by_budget,
    request_budget,
    text_tokens,
)
from reject_reason.settings import ConfigurationError, ModelSettings, Settings

INPUT_LIMIT = 16384


# ---------------------------------------------------------------- 缓冲时间


class BufferHoursTest(unittest.TestCase):
    def test_deadline_at_is_trigger_minus_buffer(self):
        """18:00 触发 + 缓冲 4h → 阶段一 14:00 结束单条处理。"""
        settings = Settings(update_hour=18, stage1_buffer_hours=4.0)
        trigger = datetime(2026, 12, 5, 18, 0, 0)
        self.assertEqual(
            settings.stage1_deadline_at(trigger), datetime(2026, 12, 5, 14, 0, 0)
        )

    def test_other_buffer_values(self):
        trigger = datetime(2026, 12, 5, 18, 0, 0)
        self.assertEqual(
            Settings(stage1_buffer_hours=2).stage1_deadline_at(trigger),
            datetime(2026, 12, 5, 16, 0, 0),
        )
        self.assertEqual(
            Settings(stage1_buffer_hours=6).stage1_deadline_at(trigger),
            datetime(2026, 12, 5, 12, 0, 0),
        )

    def test_fixed_limit_is_period_minus_buffer(self):
        """--once 无调度上下文时退化为 (24 - 缓冲) 小时：4h → 20h。"""
        self.assertEqual(Settings(stage1_buffer_hours=4).stage1_limit_seconds(), 20 * 3600)
        self.assertEqual(Settings(stage1_buffer_hours=6).stage1_limit_seconds(), 18 * 3600)

    def test_exercise_seconds_override(self):
        settings = Settings(stage1_buffer_hours=4, stage1_deadline_seconds=60)
        self.assertEqual(settings.stage1_limit_seconds(), 60)

    def test_legacy_deadline_key_is_converted(self):
        """仅配置 RR_STAGE1_DEADLINE_HOURS 时，自动按 24h 周期换算成 4 小时缓冲。"""
        settings = Settings.from_env({"RR_STAGE1_DEADLINE_HOURS": "20"})
        self.assertEqual(settings.stage1_buffer_hours, 4.0)

    def test_new_key_wins_over_legacy(self):
        settings = Settings.from_env({
            "RR_STAGE1_DEADLINE_HOURS": "20",
            "RR_STAGE1_BUFFER_HOURS": "6",
        })
        self.assertEqual(settings.stage1_buffer_hours, 6.0)

    def test_default_buffer_is_four_hours(self):
        self.assertEqual(Settings.from_env({}).stage1_buffer_hours, 4.0)

    def test_validate_rejects_buffer_outside_period(self):
        for value in (-1.0, 24.0, 30.0):
            with self.subTest(value=value), self.assertRaises(ConfigurationError):
                Settings(stage1_buffer_hours=value).validate(strict=False)

    def test_validate_accepts_zero_buffer(self):
        """0 缓冲 = 阶段一一直跑到 18:00 被抢占，合法边界。"""
        Settings(stage1_buffer_hours=0).validate(strict=False)


class AnalyzerDeadlineTest(unittest.TestCase):
    @staticmethod
    def _analyzer(settings: Settings, deadline_at):
        return DialogueAnalyzer(
            client=None, settings=settings, stage1_deadline_at=deadline_at
        )

    def test_absolute_deadline_wins_over_fixed_limit(self):
        """调度模式下按绝对时刻算剩余秒数，而不是固定 20 小时。"""
        settings = Settings(stage1_buffer_hours=4)  # 固定上限 20h
        target = datetime.now() + timedelta(hours=2)
        seconds = self._analyzer(settings, target)._deadline_seconds()
        self.assertAlmostEqual(seconds, 7200.0, delta=5.0)

    def test_past_deadline_is_zero(self):
        """14:00 之后才启动的轮次，阶段一不再消费任何新行。"""
        past = datetime.now() - timedelta(hours=1)
        self.assertEqual(self._analyzer(Settings(), past)._deadline_seconds(), 0.0)

    def test_exercise_override_ignores_absolute(self):
        settings = Settings(stage1_deadline_seconds=60)
        target = datetime.now() + timedelta(hours=10)
        self.assertEqual(self._analyzer(settings, target)._deadline_seconds(), 60.0)

    def test_no_context_falls_back_to_fixed_limit(self):
        seconds = self._analyzer(Settings(stage1_buffer_hours=4), None)._deadline_seconds()
        self.assertEqual(seconds, 20 * 3600.0)


# ------------------------------------------------------------ 输入硬上限


class InputCapTest(unittest.TestCase):
    @staticmethod
    def _model(**kwargs) -> ModelSettings:
        base = {"context_window": 32768, "max_input_tokens": INPUT_LIMIT}
        base.update(kwargs)
        return ModelSettings(**base)

    def test_effective_window_is_min_of_two_limits(self):
        self.assertEqual(
            request_budget(self._model(), PRODUCT_OPT_PART_PROMPT).effective_window,
            INPUT_LIMIT,
        )
        # 标称窗口比输入上限还小时，取更小的那个
        self.assertEqual(
            request_budget(
                self._model(context_window=8192), PRODUCT_OPT_PART_PROMPT
            ).effective_window,
            8192,
        )

    def test_cap_shrinks_usable_budget(self):
        no_cap = request_budget(
            self._model(max_input_tokens=0), PRODUCT_OPT_PART_PROMPT
        )
        capped = request_budget(self._model(), PRODUCT_OPT_PART_PROMPT)
        self.assertLess(capped.usable, no_cap.usable)
        self.assertGreater(capped.usable, 0)
        self.assertLessEqual(capped.usable, capped.hard_content_cap)

    def test_floor_never_exceeds_hard_cap(self):
        """下限保护 max(256, ...) 不能把 16384 的硬顶架空。"""
        budget = TokenBudget(
            context_window=16384,
            max_input_tokens=16384,
            system_tokens=16000,
            template_tokens=100,
            max_output_tokens=2048,
            safety_ratio=0.9,
        )
        self.assertLessEqual(budget.usable, budget.hard_content_cap)
        self.assertGreaterEqual(budget.usable, 1)

    def test_clip_respects_char_budget(self):
        budget = request_budget(self._model(), PRODUCT_OPT_PART_PROMPT)
        text = "x" * (budget.max_content_chars() + 500)
        clipped = budget.clip(text)
        self.assertEqual(len(clipped), budget.max_content_chars())
        self.assertLessEqual(text_tokens(clipped, budget.tokens_per_char), budget.usable)

    def test_clip_leaves_short_text_untouched(self):
        budget = request_budget(self._model(), PRODUCT_OPT_PART_PROMPT)
        self.assertEqual(budget.clip("短文本"), "短文本")

    def test_pack_clips_oversized_single_item(self):
        """极端长文本不能「单独成桶照发」，必须裁到输入硬顶内。"""
        budget = replace(
            request_budget(self._model(), PRODUCT_OPT_PART_PROMPT), max_items=0
        )
        long_line = "y" * (budget.max_content_chars() * 3)
        groups = list(
            pack_by_budget(
                [long_line],
                render=lambda text: text + "\n",
                budget=budget,
                clip_item=lambda text, n: text[:n],
            )
        )
        self.assertEqual(len(groups), 1)
        self.assertLessEqual(len(groups[0][0]), budget.max_content_chars())
        self.assertLessEqual(
            text_tokens(groups[0][0] + "\n", budget.tokens_per_char), budget.usable
        )

    def test_rendered_prompt_fits_input_limit(self):
        model = self._model()
        budget = request_budget(model, PRODUCT_OPT_PART_PROMPT)
        rendered = PRODUCT_OPT_PART_PROMPT.render(
            input_str=budget.clip("z" * 50000)
        )
        total = text_tokens(PRODUCT_OPT_PART_PROMPT.system, model.tokens_per_char) \
            + text_tokens(rendered, model.tokens_per_char)
        self.assertLessEqual(total, INPUT_LIMIT)

    def test_stage1_single_dialogue_also_fits(self):
        """阶段一两类提示词也走同一份有效窗口。"""
        model = self._model()
        budget = request_budget(model, REJECTION_REASON_PROMPT)
        self.assertLessEqual(budget.effective_window, INPUT_LIMIT)
        self.assertGreater(budget.max_content_chars(), 0)

    def test_validate_rejects_tiny_input_cap(self):
        settings = Settings(model=self._model(max_input_tokens=1024))
        with self.assertRaises(ConfigurationError):
            settings.validate(strict=False)

    def test_validate_accepts_default_cap(self):
        Settings(model=self._model()).validate(strict=False)

    def test_zero_cap_disables_constraint(self):
        """0 = 关闭输入硬顶，退化为只按 context_window 动态计算。"""
        settings = Settings(model=self._model(max_input_tokens=0))
        settings.validate(strict=False)
        budget = request_budget(settings.model, PRODUCT_OPT_PART_PROMPT)
        self.assertEqual(budget.effective_window, 32768)

    def test_validate_rejects_negative_cap(self):
        with self.assertRaises(ConfigurationError):
            Settings(model=self._model(max_input_tokens=-1)).validate(strict=False)


class _CaptureClient:
    """记录阶段二实际发给模型的每一条 user prompt。"""

    def __init__(self):
        self.sent: list[tuple[object, str]] = []

    async def batch(self, prompt, contents):
        self.sent.extend((prompt, content) for content in contents)
        return ["### 综合优化建议\n- 优化话术"] * len(contents)


class _FakeRepo:
    def save_all(self, records):
        return len(records)


class SummaryPromptCapTest(unittest.IsolatedAsyncioTestCase):
    async def test_every_summary_prompt_fits_input_limit(self):
        """分段 + 多层归纳全链路：实际发出的 prompt 粗估都不超过 16384。"""
        model = ModelSettings(
            context_window=32768,
            max_input_tokens=INPUT_LIMIT,
            budget_safety_ratio=0.9,
        )
        settings = Settings(model=model, dynamic_chunking=True, max_concurrency=4)
        client = _CaptureClient()
        summarizer = BusinessSummarizer(client, settings, _FakeRepo())

        # 30 条超长分析过程，必然被拆成多段并触发多层归纳
        lines = [f"{i}. 表示价格太贵不划算: " + "客户详细分析过程" * 300
                 for i in range(30)]
        result = await summarizer._suggestions(lines)

        self.assertTrue(result.strip())
        self.assertGreater(len(client.sent), 1, "应触发分段与归纳")
        for prompt, content in client.sent:
            estimated = (
                text_tokens(prompt.system, model.tokens_per_char)
                + text_tokens(content, model.tokens_per_char)
            )
            self.assertLessEqual(
                estimated, INPUT_LIMIT,
                f"[{prompt.name}] 输入粗估 {estimated} tokens 超过 {INPUT_LIMIT}",
            )


if __name__ == "__main__":
    unittest.main()
