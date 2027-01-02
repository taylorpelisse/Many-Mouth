import { memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useLocation } from "react-router-dom";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Plus, RotateCcw, Save, Settings2, Trash2 } from "lucide-react";
import { toast } from "sonner";
import {
  APP_BASE,
  apiDelete,
  apiGet,
  apiPatch,
  apiPost,
  apiUpload,
  errorMessage,
  queryString,
} from "../lib/api";
import { PROVIDERS, providerInfo, type ProviderId } from "../lib/providers";
import type {
  AdminSettings,
  InstanceInfo,
  MaintenanceJob,
  MaintenanceStatus,
  UpdateInfo,
  UpdateJob,
  UpdateStatus,
} from "../lib/types";
import { formatClock, formatTime } from "../lib/format";
import { cn } from "../lib/cn";
import { Badge, Progress } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "../components/ui/dialog";
import { PageHeader, SectionCard } from "../components/patterns";
import { FingerprintRulesCard } from "../components/patterns/fingerprint-rules-dialog";
import { FormField, SelectField } from "../components/ui/form-field";
import { IconAction } from "../components/ui/icon-action";
import { Input } from "../components/ui/input";
import { Label } from "../components/ui/label";
import { SegmentedControl, type SegmentOption } from "../components/ui/segmented";
import { Skeleton } from "../components/ui/skeleton";
import { Switch } from "../components/ui/switch";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";
import { AccessTokensSection } from "./access-tokens-section";

type SettingsResponse = AdminSettings & {
  settings?: Record<string, unknown>;
  raw?: Record<string, unknown>;
};

type SettingsTab = "system" | "common" | ProviderId | "tokens";

const SETTINGS_TABS: readonly { value: SettingsTab; label: string }[] = [
  { value: "system", label: "系统" },
  { value: "common", label: "通用" },
  ...PROVIDERS.map((provider) => ({ value: provider.id, label: provider.label })),
  { value: "tokens", label: "访问令牌" },
];

// Buddy 设置卡片与只读配置共用同一个查询，避免重复请求 /buddy/settings。
const BUDDY_SETTINGS_QUERY_KEY = ["admin", "settings", "buddy", "refresh"] as const;

type FieldSetter = (key: string, value: unknown) => void;

// 返回按字段缓存稳定的 onChange：字段组件配合 memo 使用，输入一个字段只重渲染该字段。
function useFieldHandlers(setField: FieldSetter): (key: string) => (value: unknown) => void {
  const setter = useRef(setField);
  setter.current = setField;
  return useMemo(() => {
    const cache = new Map<string, (value: unknown) => void>();
    return (key: string) => {
      let handler = cache.get(key);
      if (!handler) {
        handler = (value: unknown) => setter.current(key, value);
        cache.set(key, handler);
      }
      return handler;
    };
  }, []);
}

// 把普通回调包成引用稳定的函数，避免每次渲染都生成新 props 让 memo 失效。
function useStableCallback<A extends unknown[]>(fn: (...args: A) => void): (...args: A) => void {
  const ref = useRef(fn);
  ref.current = fn;
  return useCallback((...args: A) => ref.current(...args), []);
}

// 各后端设置页的二层分类：只渲染当前分类的卡片，切换时不再一次挂载整页表单。
const TRAE_SUB_TABS = [
  { value: "upstream", label: "上游与模型" },
  { value: "accounts", label: "账号与刷新" },
  { value: "limits", label: "并发与限流" },
  { value: "runtime", label: "运行与只读" },
] as const;
type TraeSubTab = (typeof TRAE_SUB_TABS)[number]["value"];

const XHX_SUB_TABS = [
  { value: "upstream", label: "上游与模型" },
  { value: "accounts", label: "账号与刷新" },
  { value: "limits", label: "并发与限流" },
  { value: "runtime", label: "运行与只读" },
] as const;
type XhxSubTab = (typeof XHX_SUB_TABS)[number]["value"];

const BUDDY_SUB_TABS = [
  { value: "upstream", label: "上游与模型" },
  { value: "accounts", label: "账号与刷新" },
  { value: "limits", label: "并发与限流" },
  { value: "runtime", label: "运行与只读" },
] as const;
type BuddySubTab = (typeof BUDDY_SUB_TABS)[number]["value"];

function readSettingsTab(): SettingsTab {
  const hash = window.location.hash.replace("#", "");
  return SETTINGS_TABS.some((item) => item.value === hash)
    ? (hash as SettingsTab)
    : "system";
}

// 模型返回：控制 /v1/models 列出哪些 Trae 前缀通道（IDE / SOLO / AGENT）的模型及合并规则
const MODEL_RESPONSE_KEYS = [
  "models_list_ide",
  "models_list_solo",
  "models_list_agent",
  "models_merge_channels",
] as const;

const BOOLEAN_KEYS = [
  "native_v5",
  "native_continuation",
  "native_multi_model_continuation",
  "reasoning_as_content",
  "prewarm_catalogs",
  "prefer_expiring_credits",
  "native_summary_parallel",
] as const;

// Trae 面板里的数字输入字段：清空或非法值不提交，避免后端收到 NaN 或空串。
const TRAE_NUMERIC_KEYS = [
  "refresh_interval",
  "model_catalog_ttl",
  "account_stagger_seconds",
  "account_jitter_seconds",
  "schedule_jitter_minutes",
  "token_refresh_margin_hours",
  "default_concurrency",
  "account_cooldown",
  "credit_exhausted_cooldown_trae",
  "credit_exhausted_cooldown_xhx",
  "credit_exhausted_cooldown_buddy",
  "account_failover_limit",
  "first_token_timeout",
  "min_account_credits",
  "session_credit_share",
  "account_rotation_idle_seconds",
  "native_interval",
  "native_retries",
  "native_summary_parallel_workers",
  "conversation_affinity_ttl",
  "native_history_ttl",
  "stream_heartbeat",
  "billing_window_seconds",
  "billing_scan_seconds",
  "max_request_bytes",
  "tool_result_max_chars",
  "history_max_chars",
  "history_max_messages",
] as const;

// 自动更新允许的范围：补丁（1.6.1 → 1.6.2）、小版本（→ 1.7.0）；大版本留给「一键更新」手动确认
type AutoUpdateScope = "patch" | "minor";
const AUTO_UPDATE_SCOPES: readonly SegmentOption<AutoUpdateScope>[] = [
  { value: "patch", label: "仅补丁" },
  { value: "minor", label: "补丁和小版本" },
];

// 重启期间服务不可达属于正常现象，超过这个时长才判定失败
const UPDATE_OFFLINE_LIMIT = 10 * 60_000;
// 重启后前端文件已整体替换，用它记下结果，刷新后再提示
const UPDATE_DONE_KEY = "many-mouth:update-done";

function isActiveJob(job: UpdateJob | null) {
  return (
    job?.status === "downloading" ||
    job?.status === "installing" ||
    job?.status === "restarting"
  );
}

function updateButtonLabel(job: UpdateJob | null, pending: boolean) {
  // 进度放在卡片下方的进度条里，按钮只表明当前阶段
  if (job?.status === "downloading") return "下载中…";
  if (job?.status === "installing") return "安装中…";
  if (job?.status === "restarting") return "重启中…";
  return pending ? "准备中…" : "一键更新";
}

function UpdateNotes({ notes }: { notes: string }) {
  // Release 正文是 markdown；这里只做分段、条目和加粗的轻量还原
  const lines = notes
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);
  if (!lines.length) return null;
  return (
    <div className="mt-3 max-h-56 space-y-1 overflow-auto rounded-tile bg-canvas px-3 py-3 text-xs leading-relaxed text-muted">
      {lines.map((line, index) => {
        const text = line.replace(/\*\*/g, "");
        if (line.startsWith("#")) {
          return (
            // 首个标题不再额外加上内边距，保证日志块上下都是 12px
            <p key={index} className="pt-2 first:pt-0 font-medium text-ink">
              {text.replace(/^#+\s*/, "")}
            </p>
          );
        }
        if (line.startsWith("- ")) {
          return (
            <p key={index} className="pl-3">
              · {text.slice(2)}
            </p>
          );
        }
        return <p key={index}>{text}</p>;
      })}
    </div>
  );
}

type GitHubTokenStatus = { ok: boolean; configured: boolean };

function GitHubTokenDialog({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const queryClient = useQueryClient();
  const [token, setToken] = useState("");
  const tokenQuery = useQuery({
    queryKey: ["admin", "update", "token"],
    queryFn: () => apiGet<GitHubTokenStatus>("/update/token"),
    enabled: open,
    staleTime: 0,
  });
  const configured = Boolean(tokenQuery.data?.configured);

  useEffect(() => {
    if (open) setToken("");
  }, [open]);

  const save = useMutation({
    mutationFn: () =>
      apiPost<GitHubTokenStatus>("/update/token", { token: token.trim() }),
    onSuccess: (data) => {
      toast.success(data.configured ? "GitHub Token 已保存" : "GitHub Token 已清除");
      queryClient.invalidateQueries({ queryKey: ["admin", "update", "token"] });
      queryClient.invalidateQueries({ queryKey: ["admin", "update"] });
      onOpenChange(false);
    },
    onError: (error) => toast.error(errorMessage(error, "保存失败")),
  });

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>GitHub Token</DialogTitle>
          <DialogDescription>
            检查更新时附带 GitHub Token，避免匿名访问 GitHub API 触发 403 限流。Token 只保存在本地，留空保存可清除。
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="github-token">Personal Access Token</Label>
          <Input
            id="github-token"
            type="password"
            autoComplete="off"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            placeholder={configured ? "已配置，输入新 Token 可替换" : "ghp_...（留空保存可清除）"}
          />
          <p className="text-xs text-muted">
            {configured
              ? "当前已配置 Token"
              : "当前未配置 Token，匿名访问可能被 GitHub 限流"}
          </p>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button disabled={save.isPending} onClick={() => save.mutate()}>
            {save.isPending ? "保存中…" : "保存"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

type BuddySettingsData = {
  settings?: Record<string, unknown>;
  native?: Record<string, unknown>;
};

function ParallelWorkersDialog({
  open,
  onOpenChange,
  value,
  onSave,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  value: unknown;
  onSave: (value: number) => void;
}) {
  const current = typeof value === "number" && Number.isFinite(value) ? value : 3;
  const [draft, setDraft] = useState(String(current));
  useEffect(() => {
    if (open) setDraft(String(current));
  }, [open, current]);
  const parsed = Number.parseInt(draft, 10);
  const valid = Number.isFinite(parsed) && parsed >= 2 && parsed <= 10;
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>分段压缩并行数</DialogTitle>
          <DialogDescription>
            开启「分段压缩并行」时同时压缩的块数，最小 2、最大 10，默认 3。
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="parallel-workers">并行数</Label>
          <Input
            id="parallel-workers"
            inputMode="numeric"
            value={draft}
            onChange={(event) => setDraft(event.target.value.replace(/[^\d]/g, ""))}
            placeholder="3"
          />
          {valid ? (
            <p className="text-xs text-muted">当前：{current}</p>
          ) : (
            <p className="text-xs text-danger">请输入 2 ~ 10 之间的整数</p>
          )}
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button
            disabled={!valid}
            onClick={() => {
              if (!valid) return;
              onSave(parsed);
              onOpenChange(false);
            }}
          >
            保存
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

const CACHED_INFER_PRECISION_OPTIONS = [
  { value: "high", label: "高精度（5 位小数积分）" },
  { value: "standard", label: "标准（2 位小数积分）" },
  { value: "off", label: "关闭" },
];

const BUDDY_PLATFORM_OPTIONS = [
  { value: "workbuddy", label: "WorkBuddy" },
  { value: "codebuddy", label: "CodeBuddy" },
];

// 后端可能返回 workbuddy / ide 等平台值，这里统一映射为下拉选项值。
function normalizeBuddyPlatform(raw: unknown): string {
  const text = String(raw ?? "").trim().toLowerCase();
  return ["codebuddy", "code-buddy", "codebuddyide", "codebuddy-ide", "codebuddycn", "ide"].includes(text)
    ? "codebuddy"
    : "workbuddy";
}

function textListValue(raw: unknown): string {
  if (Array.isArray(raw)) return raw.map((item) => String(item)).join(", ");
  return raw === undefined || raw === null ? "" : String(raw);
}

const DURATION_SECONDS = { s: 1, min: 60, h: 3600 } as const;
type DurationUnit = keyof typeof DURATION_SECONDS;
type DurationBaseUnit = DurationUnit | "days";
const DURATION_BASE_SECONDS: Record<DurationBaseUnit, number> = {
  ...DURATION_SECONDS,
  days: 86400,
};

function roundDuration(value: number): number {
  return Math.round(value * 10000) / 10000;
}

// 运行时长展示按量级选择单位：满一小时用 h，满一分钟用 min，其余用 s。
function formatUptime(seconds: number): string {
  if (!Number.isFinite(seconds)) return "—";
  if (seconds >= 3600) return `${roundDuration(seconds / 3600)} h`;
  if (seconds >= 60) return `${roundDuration(seconds / 60)} min`;
  return `${roundDuration(seconds)} s`;
}

const BUDDY_NUMBER_RANGES: Record<string, readonly [number, number]> = {
  default_concurrency: [1, 1000],
  min_account_credits: [0, 1e9],
  session_credit_share: [0, 100],
  account_min_interval: [0, 3],
  account_stagger_seconds: [0, 600],
  account_jitter_seconds: [0, 3600],
  schedule_jitter_minutes: [0, 180],
};

// Buddy 设置卡片共用同一份查询与自动保存逻辑，避免各卡片重复请求 /buddy/settings。
function useBuddySettingsEditor(onSavingChange?: (saving: boolean) => void) {
  const queryClient = useQueryClient();
  const [values, setValues] = useState<Record<string, unknown>>({});
  const timers = useRef<Record<string, number>>({});
  const query = useQuery({
    queryKey: BUDDY_SETTINGS_QUERY_KEY,
    queryFn: () => apiGet<BuddySettingsData>("/buddy/settings"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  useEffect(() => {
    const settings = query.data?.settings;
    if (!settings) return;
    setValues({
      ...settings,
      endpoint: settings.endpoint ?? "",
      prefix_path: settings.prefix_path ?? "",
      platform: normalizeBuddyPlatform(settings.platform),
      endpoints: textListValue(settings.endpoints),
      user_agent: settings.user_agent ?? "",
      ide_version: settings.ide_version ?? "",
      default_concurrency: settings.default_concurrency ?? 3,
      min_account_credits: settings.min_account_credits ?? 100,
      session_credit_share: settings.session_credit_share ?? 50,
      account_min_interval: settings.account_min_interval ?? 1,
      enterprise_skip_device_token: Boolean(settings.enterprise_skip_device_token),
      credit_refresh_times: settings.credit_refresh_times ?? "10:00",
      token_refresh_times: settings.token_refresh_times ?? "10:30",
      schedule_jitter_minutes: settings.schedule_jitter_minutes ?? 10,
      account_stagger_seconds: settings.account_stagger_seconds ?? 10,
      account_jitter_seconds: settings.account_jitter_seconds ?? 10,
      prefer_expiring: Boolean(settings.prefer_expiring),
      checkin_auto: Boolean(settings.checkin_auto),
      checkin_auto_time: settings.checkin_auto_time ? String(settings.checkin_auto_time) : "09:00,21:00",
      checkin_ungrouped: settings.checkin_ungrouped ?? true,
    });
  }, [query.data]);
  useEffect(
    () => () => {
      Object.values(timers.current).forEach((timer) => window.clearTimeout(timer));
    },
    [],
  );
  const saveMutation = useMutation({
    mutationFn: ({ key, value }: { key: string; value: unknown }) =>
      apiPatch<BuddySettingsData>("/buddy/settings", { values: { [key]: value } }),
    onSuccess: (data, variables) => {
      const actual = data.settings?.[variables.key];
      if (actual !== undefined) {
        setValues((current) =>
          current[variables.key] === variables.value
            ? { ...current, [variables.key]: actual }
            : current,
        );
      }
      if (variables.key === "httpdns_token") {
        setValues((current) => ({ ...current, httpdns_token: "" }));
      }
      queryClient.setQueryData(BUDDY_SETTINGS_QUERY_KEY, (prev: BuddySettingsData | undefined) => ({
        ...(prev ?? {}),
        ...data,
      }));
      void queryClient.invalidateQueries({ queryKey: ["admin", "maintenance", "buddy"] });
    },
    onError: (error) => {
      toast.error(errorMessage(error));
      void query.refetch();
    },
  });
  useEffect(() => {
    onSavingChange?.(saveMutation.isPending);
  }, [onSavingChange, saveMutation.isPending]);
  useEffect(() => () => onSavingChange?.(false), [onSavingChange]);
  function setField(key: string, value: unknown) {
    const currentTimer = timers.current[key];
    if (currentTimer) window.clearTimeout(currentTimer);
    const range = BUDDY_NUMBER_RANGES[key];
    if (range) {
      if (typeof value !== "number" || !Number.isFinite(value)) return;
      if (value < range[0] || value > range[1]) return;
    }
    setValues((current) => ({ ...current, [key]: value }));
    if (typeof value === "boolean" || key === "platform") {
      delete timers.current[key];
      saveMutation.mutate({ key, value });
      return;
    }
    if (key === "endpoint") {
      const text = String(value).trim();
      if (text && !/^https?:\/\//.test(text)) return;
    }
    if (key === "httpdns_token" && !String(value).trim()) {
      return;
    }
    if (key === "checkin_auto_time") {
      // 逗号分隔的 1 到 2 个 HH:MM，全部写合法了才保存
      const parts = splitTimes(String(value));
      if (!parts || parts.length === 0 || parts.length > 2) return;
    }
    if (key === "credit_refresh_times" || key === "token_refresh_times") {
      const text = String(value).trim();
      // 留空表示关闭；非空时必须每项都是 HH:MM，全部写合法了才保存
      if (text && splitTimes(text) === null) return;
    }
    timers.current[key] = window.setTimeout(() => {
      delete timers.current[key];
      saveMutation.mutate({ key, value: typeof value === "string" ? value.trim() : value });
    }, 800);
  }
  const field = useFieldHandlers(setField);
  return { query, values, field };
}

const BuddyUpstreamCard = memo(function BuddyUpstreamCard({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const { values, field } = useBuddySettingsEditor(onSavingChange);
  return (
    <SectionCard
      title="上游连接"
      description="WorkBuddy / CodeBuddy 官方接口与客户端标识；修改后需重启服务生效"
    >
      <div className="grid gap-3 md:grid-cols-2">
        <TextField
          label="上游地址"
          hint="留空使用官方默认地址；修改后需重启"
          value={values.endpoint}
          onChange={field("endpoint")}
        />
        <TextField
          label="路径前缀"
          hint="接口路径前缀，默认 /plugin；修改后需重启"
          value={values.prefix_path}
          onChange={field("prefix_path")}
        />
        <SelectField
          label="平台"
          hint="切换平台会重置候选来源；修改后需重启"
          value={String(values.platform ?? "workbuddy")}
          onValueChange={field("platform")}
          options={BUDDY_PLATFORM_OPTIONS}
        />
        <TextField
          label="候选来源"
          hint="逗号分隔多个候选地址；留空使用平台默认；修改后需重启"
          value={values.endpoints}
          onChange={field("endpoints")}
        />
        <TextField
          label="User-Agent"
          hint="客户端请求头，默认 WorkBuddy/5.13.2 CLI/2.185.0；修改后需重启"
          value={values.user_agent}
          onChange={field("user_agent")}
        />
        <TextField
          label="IDE 版本"
          hint="X-IDE-Version 头，默认 5.13.2；修改后需重启"
          value={values.ide_version}
          onChange={field("ide_version")}
        />
      </div>
    </SectionCard>
  );
});

const BuddySettingsCard = memo(function BuddySettingsCard({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const { values, field } = useBuddySettingsEditor(onSavingChange);
  const maintenanceQuery = useQuery({
    queryKey: ["admin", "maintenance", "buddy"],
    queryFn: () => apiGet<MaintenanceStatus>("/buddy/maintenance"),
    refetchInterval: 60_000,
    refetchOnWindowFocus: false,
  });
  return (
    <>
      <SectionCard
        title="账号节奏"
        description="全部账号的定时任务与批量刷新均错峰执行：随机顺序，账号间保留间隔与抖动"
      >
        <div className="grid gap-3 md:grid-cols-2">
          <DurationField
            label="账号间隔"
            baseUnit="s"
            unit="s"
            hint="每个账号之间的最小间隔"
            value={values.account_stagger_seconds}
            onChange={field("account_stagger_seconds")}
          />
          <DurationField
            label="随机抖动上限"
            baseUnit="s"
            unit="min"
            hint="在间隔之上额外随机等待"
            value={values.account_jitter_seconds}
            onChange={field("account_jitter_seconds")}
          />
          <DurationField
            label="定时抖动"
            baseUnit="min"
            unit="min"
            hint="定时任务到点后随机延迟上限（min），避免整点集中请求上游"
            value={values.schedule_jitter_minutes}
            onChange={field("schedule_jitter_minutes")}
          />
        </div>
      </SectionCard>
      <SectionCard
        title="定时刷新"
        description="令牌与积分刷新时刻；留空关闭对应任务"
      >
        <div className="grid gap-3 md:grid-cols-2">
          <TextField
            label="令牌刷新时刻"
            hint="只刷新到期账号令牌；逗号分隔，如 10:30；需开启「Buddy 令牌自动刷新」；留空关闭"
            value={values.token_refresh_times}
            onChange={field("token_refresh_times")}
          />
          <TextField
            label="积分刷新时刻"
            hint="逗号分隔，如 10:00；留空关闭"
            value={values.credit_refresh_times}
            onChange={field("credit_refresh_times")}
          />
        </div>
      </SectionCard>
      <SectionCard
        title="维护状态"
        description="账号定时任务最近一次执行结果"
      >
        <MaintenanceStatusLines status={maintenanceQuery.data} showTokenEndpoints={false} />
      </SectionCard>
    </>
  );
});

const BuddyLimitsCard = memo(function BuddyLimitsCard({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const { values, field } = useBuddySettingsEditor(onSavingChange);
  return (
    <SectionCard
      title="并发与限流"
      description="账号并发、积分阈值与调用间隔；保存后立即生效"
    >
      <div className="grid gap-3 md:grid-cols-2">
        <NumberField
          label="单账号并发数"
          hint="同一账号同时处理的请求数，超出排队（1 ~ 1000，默认 3）"
          value={values.default_concurrency}
          onChange={field("default_concurrency")}
        />
        <NumberField
          label="最低积分阈值"
          hint="可用积分低于此值的账号不接新请求；0 表示不限，未刷新过积分的账号不受限"
          value={values.min_account_credits}
          onChange={field("min_account_credits")}
        />
        <NumberField
          label="单会话消耗占比（%）"
          hint="单会话消耗达到账号余额此比例后可换号，0 表示不换"
          value={values.session_credit_share}
          onChange={field("session_credit_share")}
        />
        <DurationField
          label="单账号最小调用间隔"
          baseUnit="s"
          unit="s"
          integerBase={false}
          hint="同一账号两次上游调用的最小间隔（0 ~ 3 s），0 按默认 1 s"
          value={values.account_min_interval}
          onChange={field("account_min_interval")}
        />
      </div>
    </SectionCard>
  );
});

const BuddyBehaviorCard = memo(function BuddyBehaviorCard({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const { values, field } = useBuddySettingsEditor(onSavingChange);
  return (
    <SectionCard
      title="行为开关"
      description="保存后立即生效"
    >
      <div className="grid gap-3 md:grid-cols-2">
        <ToggleRow
          label="临期积分优先"
          hint="新对话优先选用 7 天内有过期积分的账号"
          checked={Boolean(values.prefer_expiring)}
          onChange={field("prefer_expiring")}
        />
        <ToggleRow
          label="企业账号跳过设备令牌"
          hint="CodeBuddy 平台默认开启；WorkBuddy 按此项"
          checked={Boolean(values.enterprise_skip_device_token)}
          onChange={field("enterprise_skip_device_token")}
        />
      </div>
      <div className="mt-3">
        <FingerprintRulesCard provider="buddy" />
      </div>
    </SectionCard>
  );
});

const BuddySettingsPanel = memo(function BuddySettingsPanel({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const [subTab, setSubTab] = useState<BuddySubTab>("upstream");
  return (
    <div className="space-y-4">
      <div className="flex">
        <SegmentedControl
          value={subTab}
          onChange={setSubTab}
          options={BUDDY_SUB_TABS}
          ariaLabel="Buddy 设置分类"
          size="sm"
        />
      </div>
      {subTab === "upstream" ? (
        <>
          <BuddyUpstreamCard onSavingChange={onSavingChange} />
          <BuddyBehaviorCard onSavingChange={onSavingChange} />
        </>
      ) : null}
      {subTab === "accounts" ? <BuddySettingsCard onSavingChange={onSavingChange} /> : null}
      {subTab === "limits" ? <BuddyLimitsCard onSavingChange={onSavingChange} /> : null}
      {subTab === "runtime" ? (
        <>
          <RuntimeInfoSection provider="buddy" />
          <ReadonlyConfigSection provider="buddy" />
        </>
      ) : null}
    </div>
  );
});

export function SettingsPage() {
  const [tab, setTab] = useState<SettingsTab>(readSettingsTab);
  const [saving, setSaving] = useState(false);
  const location = useLocation();

  // 分类写进 hash，刷新或从别处跳回来都能停在原来那一页
  useEffect(() => {
    const sync = () => setTab(readSettingsTab());
    window.addEventListener("hashchange", sync);
    return () => window.removeEventListener("hashchange", sync);
  }, []);

  function changeTab(next: SettingsTab) {
    setTab(next);
    window.location.hash = next === "system" ? "" : next;
  }

  // 从仪表盘或页头的更新标记跳进来时，直接落在系统页并滚到「版本更新」卡片。
  // 用 location 而不是首次渲染读取：已经停在设置页时点标记不会重新挂载。
  const focusUpdate = useMemo(
    () => new URLSearchParams(location.search).get("focus") === "update",
    [location.search],
  );
  const focusConsumed = useRef(false);

  useEffect(() => {
    if (focusUpdate && !focusConsumed.current) changeTab("system");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [focusUpdate]);

  return (
    <>
      <PageHeader
        title="设置"
        description="并发、上游、安全与运行信息，修改后自动保存"
        actions={
          <span className="text-xs text-muted">
            {saving ? "保存中…" : "修改后自动保存"}
          </span>
        }
      />
      <div className="-mt-4 mb-4">
        <SegmentedControl
          value={tab}
          onChange={changeTab}
          options={SETTINGS_TABS}
          ariaLabel="设置分类"
        />
      </div>
      {tab === "system" || tab === "common" || tab === "trae" ? (
        <TraeSettingsPanel tab={tab} onSavingChange={setSaving} />
      ) : null}
      {tab === "xhx" ? <XhxSettingsPanel onSavingChange={setSaving} /> : null}
	{tab === "buddy" ? <BuddySettingsPanel onSavingChange={setSaving} /> : null}
      {tab === "tokens" ? <AccessTokensSection /> : null}
    </>
  );
}

const RuntimeInfoSection = memo(function RuntimeInfoSection({ provider }: { provider: ProviderId }) {
  const instanceQuery = useQuery({
    queryKey: ["admin", "instance", provider],
    queryFn: () => apiGet<InstanceInfo>(`/instance${queryString({ provider })}`),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const instance = instanceQuery.data;
  const concurrencyLimit = instance?.concurrency_limit ?? 0;
  return (
    <SectionCard
      title="运行信息"
      description="实例运行状态与基本信息"
    >
      <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
        <InfoTile label="版本" value={instance?.version || "—"} />
        <InfoTile label="账号数" value={instance?.accounts ?? "—"} />
        <InfoTile
          label="总并发上限"
          value={
            instanceQuery.isLoading
              ? "—"
              : concurrencyLimit > 0
                ? concurrencyLimit
                : "不限"
          }
        />
        <InfoTile label="PID" value={instance?.pid ?? "—"} />
        <InfoTile
          label="运行时长"
          value={
            instance?.uptime_seconds === undefined || instance?.uptime_seconds === null
              ? "—"
              : formatUptime(instance.uptime_seconds)
          }
        />
        <InfoTile label="启动时间" value={formatTime(instance?.started_at)} />
        <InfoTile label="运行模式" value={instance?.mode || "—"} />
        <InfoTile label="数据库" value={instance?.database || "—"} />
      </div>
    </SectionCard>
  );
});

const ReadonlyConfigSection = memo(function ReadonlyConfigSection({ provider }: { provider: ProviderId }) {
  // buddy 复用设置卡片的查询缓存，不再重复请求 /buddy/settings。
  const settingsQuery = useQuery({
    queryKey:
      provider === "buddy"
        ? BUDDY_SETTINGS_QUERY_KEY
        : ["admin", "settings", "readonly", provider],
    queryFn: () =>
      apiGet<{ settings?: Record<string, unknown>; raw?: Record<string, unknown> }>(
        `/${provider}/settings`,
      ),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const settings = useMemo(() => {
    const source = settingsQuery.data;
    const bag = (source?.settings ?? source?.raw ?? source) as Record<string, unknown> | undefined;
    return bag ?? {};
  }, [settingsQuery.data]);
  const description =
    provider === "trae"
      ? "以下字段需修改 .env 并重启服务"
      : provider === "xhx"
        ? "当前运行时配置；可编辑项请在上方修改"
        : "当前运行时配置；可编辑项请在上方修改";
  return (
    <SectionCard title="只读配置" description={description}>
      {settingsQuery.isLoading ? (
        <p className="text-xs text-muted">正在读取配置…</p>
      ) : (
        <details>
          <summary className="cursor-pointer text-13 text-muted">
            展开查看 {Object.keys(settings).length} 项
          </summary>
          <dl className="mt-3 divide-y divide-border/70 text-13">
            {Object.entries(settings)
              .filter(([key]) => key !== "ok" && key !== "settings" && key !== "raw")
              .map(([key, value]) => (
                <div key={key} className="flex items-center justify-between gap-4 py-2">
                  <dt className="font-mono text-xs text-muted">{key}</dt>
                  <dd className="break-all text-right text-xs text-ink">
                    {typeof value === "object" ? JSON.stringify(value) : String(value)}
                  </dd>
                </div>
              ))}
          </dl>
        </details>
      )}
    </SectionCard>
  );
});

type TraeSettingsPanelProps = {
  tab: "system" | "common" | "trae";
  onSavingChange?: (saving: boolean) => void;
};

const TraeSettingsPanel = memo(function TraeSettingsPanel({ tab, onSavingChange }: TraeSettingsPanelProps) {
  const queryClient = useQueryClient();
  const [values, setValues] = useState<Record<string, unknown>>({
    native_multi_model_continuation: true,
  });
  const timers = useRef<Record<string, number>>({});
  const [currentPassword, setCurrentPassword] = useState("");
  const [newPassword, setNewPassword] = useState("");
  const [passwordPending, setPasswordPending] = useState(false);
  const [job, setJob] = useState<UpdateJob | null>(null);
  const [githubTokenOpen, setGithubTokenOpen] = useState(false);
  const [parallelWorkersOpen, setParallelWorkersOpen] = useState(false);
  const [traeSub, setTraeSub] = useState<TraeSubTab>("upstream");
  const importInputRef = useRef<HTMLInputElement | null>(null);
  const jobActive = isActiveJob(job);

  const settingsQuery = useQuery({
    queryKey: ["admin", "settings", "trae"],
    queryFn: () => apiGet<SettingsResponse>("/common/settings"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });

  // 从仪表盘或页头的更新标记跳进来时，直接落在系统页并滚到「版本更新」卡片。
  // 用 location 而不是首次渲染读取：已经停在设置页时点标记不会重新挂载。
  const location = useLocation();
  const focusUpdate = useMemo(
    () => new URLSearchParams(location.search).get("focus") === "update",
    [location.search],
  );
  const focusConsumed = useRef(false);

  useEffect(() => {
    if (
      !focusUpdate ||
      focusConsumed.current ||
      tab !== "system" ||
      settingsQuery.isLoading
    ) {
      return;
    }
    const card = document.getElementById("update-card");
    if (!card) return;
    focusConsumed.current = true;
    card.scrollIntoView({ behavior: "smooth", block: "start" });
    // 参数只用来定位一次，清掉后再切标签或刷新不会反复滚动
    const url = new URL(window.location.href);
    url.searchParams.delete("focus");
    window.history.replaceState(null, "", url.pathname + url.search + url.hash);
  }, [focusUpdate, tab, settingsQuery.isLoading]);
  const updateQuery = useQuery({
    queryKey: ["admin", "update"],
    // 每 1 小时检查一次，走后端 1 小时缓存（只有手动点「检查更新」才强制 fresh）
    queryFn: () => apiGet<UpdateInfo>("/update"),
    refetchInterval: 3_600_000,
    staleTime: 3_600_000,
    refetchOnWindowFocus: false,
  });
  const maintenanceQuery = useQuery({
    queryKey: ["admin", "maintenance", "trae"],
    queryFn: () => apiGet<MaintenanceStatus>("/trae/maintenance"),
    refetchInterval: 60_000,
    refetchOnWindowFocus: false,
  });

  const settings = useMemo(() => {
    const source = settingsQuery.data;
    return {
      ...(source?.raw ?? {}),
      ...(source?.settings ?? {}),
      ...(source ?? {}),
    } as Record<string, unknown>;
  }, [settingsQuery.data]);

  useEffect(() => {
    setValues(settings);
  }, [settings]);

  useEffect(
    () => () => {
      Object.values(timers.current).forEach((timer) => window.clearTimeout(timer));
    },
    [],
  );

  const saveMutation = useMutation({
    mutationFn: ({ key, value }: { key: string; value: unknown }) =>
      apiPatch<{
        ok: boolean;
        persisted: boolean;
        changed: string[];
        settings?: Record<string, unknown>;
      }>("/common/settings", { values: { [key]: value } }),
    onSuccess: (data, variables) => {
      const actual = data.settings?.[variables.key];
      setValues((current) => {
        if (actual === undefined || current[variables.key] !== variables.value) {
          return current;
        }
        return { ...current, [variables.key]: actual };
      });
      queryClient.invalidateQueries({ queryKey: ["admin", "models"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  useEffect(() => {
    onSavingChange?.(saveMutation.isPending);
  }, [onSavingChange, saveMutation.isPending]);
  useEffect(() => () => onSavingChange?.(false), [onSavingChange]);

  const updateMutation = useMutation({
    mutationFn: () =>
      apiPost<{
        ok: boolean;
        started?: boolean;
        latest?: string;
        error?: string;
        job?: UpdateJob;
      }>("/update/apply", {}),
    onSuccess: (data) => {
      if (!data.ok) {
        toast.error(
          data.error === "no_update"
            ? "当前已是最新版本"
            : data.error || "更新失败",
        );
        return;
      }
      if (data.job) setJob(data.job);
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const importMutation = useMutation({
    mutationFn: (file: File) =>
      apiUpload<{
        ok: boolean;
        started?: boolean;
        latest?: string;
        error?: string;
        job?: UpdateJob;
      }>("/update/import", file, { contentType: "application/zip" }),
    onSuccess: (data) => {
      if (!data.ok) {
        toast.error(data.error || "导入失败");
        return;
      }
      if (data.job) setJob(data.job);
      toast.success(`已开始安装导入的 ${data.latest || "安装包"}`);
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const checkUpdateMutation = useMutation({
    mutationFn: () => apiGet<UpdateInfo>(`/update${queryString({ force: 1 })}`),
    onSuccess: (data) => {
      queryClient.setQueryData(["admin", "update"], data);
      if (data.error) {
        toast.error(`检查失败：${data.error}`);
      } else if (data.available) {
        toast.success(`发现新版本 ${data.latest}`);
      } else {
        toast.success("已是最新版本");
      }
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  // 进度由服务端保存，进入页面时先同步一次：刷新或换设备都能接着看到
  useEffect(() => {
    let cancelled = false;
    const flash = window.localStorage.getItem(UPDATE_DONE_KEY);
    apiGet<UpdateStatus>("/update/status")
      .then((data) => {
        if (cancelled) return;
        if (data.job) setJob(data.job);
        if (data.job?.status === "done") {
          toast.success(`已更新到 ${data.job.target}`);
          void apiDelete("/update");
          setJob(null);
        } else if (flash) {
          toast.success(`已更新到 ${flash}`);
        }
        if (flash) window.localStorage.removeItem(UPDATE_DONE_KEY);
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (!jobActive) return;
    let cancelled = false;
    let inFlight = false;
    let offlineSince = 0;

    const timer = window.setInterval(async () => {
      if (inFlight) return;
      inFlight = true;
      try {
        const data = await apiGet<UpdateStatus>("/update/status");
        if (cancelled) return;
        offlineSince = 0;
        if (!data.job) {
          setJob(null);
          return;
        }
        if (data.job.status === "done") {
          window.localStorage.setItem(UPDATE_DONE_KEY, data.job.target);
          window.location.reload();
          return;
        }
        setJob(data.job);
        if (data.job.status === "failed") {
          toast.error(`更新失败：${data.job.error || "未知原因"}`);
        }
      } catch {
        if (cancelled) return;
        if (!offlineSince) offlineSince = Date.now();
        if (Date.now() - offlineSince > UPDATE_OFFLINE_LIMIT) {
          window.clearInterval(timer);
          setJob((current) =>
            current
              ? {
                  ...current,
                  status: "failed",
                  error: "服务长时间无响应，请检查 data/update/update.log",
                }
              : current,
          );
          toast.error("更新未完成，服务长时间无响应");
        } else {
          // 安装和重启期间服务不可达，按重启中展示
          setJob((current) =>
            current ? { ...current, status: "restarting" } : current,
          );
        }
      } finally {
        inFlight = false;
      }
    }, 1000);
    return () => {
      window.clearInterval(timer);
      cancelled = true;
    };
  }, [jobActive]);

  function setField(key: string, value: unknown) {
    const currentTimer = timers.current[key];
    if (currentTimer) window.clearTimeout(currentTimer);
    if ((TRAE_NUMERIC_KEYS as readonly string[]).includes(key)) {
      if (typeof value !== "number" || !Number.isFinite(value)) return;
    }
    setValues((current) => ({ ...current, [key]: value }));
    if (
      (BOOLEAN_KEYS as readonly string[]).includes(key) ||
      (MODEL_RESPONSE_KEYS as readonly string[]).includes(key) ||
      key === "stream_heartbeat_failover" ||
      key === "stream_smooth" ||
      key === "auto_update"
    ) {
      delete timers.current[key];
      saveMutation.mutate({ key, value });
      return;
    }
    timers.current[key] = window.setTimeout(() => {
      delete timers.current[key];
      saveMutation.mutate({ key, value });
    }, 800);
  }

  // 积分刷新时刻可以填多个，全部写合法了才保存
  function saveCreditTimes(value: string) {
    setValues((current) => ({ ...current, credit_refresh_times: value }));
    if (splitTimes(value) === null) return;
    saveMutation.mutate({ key: "credit_refresh_times", value });
  }

  // 自动更新允许的范围：改完立即保存
  function changeAutoUpdateScope(value: AutoUpdateScope) {
    setValues((current) => ({ ...current, auto_update_scope: value }));
    saveMutation.mutate({ key: "auto_update_scope", value });
  }

  const field = useFieldHandlers(setField);
  const saveCreditTimesStable = useStableCallback(saveCreditTimes);
  const changeAutoUpdateScopeStable = useStableCallback(changeAutoUpdateScope);

  async function changePassword(event: React.FormEvent) {
    event.preventDefault();
    if (newPassword.length < 8) {
      toast.error("新密码至少 8 位");
      return;
    }
    setPasswordPending(true);
    try {
      await apiPost("/password", {
        current_password: currentPassword,
        new_password: newPassword,
      });
      // 改密后服务端会清掉全部旧会话，这里直接回到登录页
      toast.success("管理员密码已更新，请重新登录");
      setCurrentPassword("");
      setNewPassword("");
      window.location.assign(`${APP_BASE}/login`);
    } catch (error) {
      toast.error(errorMessage(error, "修改失败"));
    } finally {
      setPasswordPending(false);
    }
  }

  const updateInfo = updateQuery.data;
  const hasUpdate = Boolean(updateInfo?.available);
  // 「服务端续聊」开关决定 Trae 粘性规则：开启时按会话续聊时长粘住账号，关闭时回退为按空闲换号。
  // 设置尚未加载完成时按默认值（开启）处理，避免首帧把续聊时长字段误置灰。
  const nativeContinuation = values.native_continuation !== false;
  const autoUpdateScope: AutoUpdateScope =
    values.auto_update_scope === "minor" ? "minor" : "patch";
  const installerManaged = Boolean(updateInfo?.installer_managed);
  const autoUpdateDisabled =
    Boolean(updateInfo?.disabled) || (!installerManaged && Boolean(updateInfo?.self_update_disabled));
  const autoUpdateOptions = useMemo(
    () =>
      AUTO_UPDATE_SCOPES.map((option) => ({
        ...option,
        disabled: autoUpdateDisabled,
      })),
    [autoUpdateDisabled],
  );
  // 后端按阶段给出 1-100 的单调曲线，页面只展示这一条进度
  const progressPercent = !job
    ? 0
    : Math.min(100, Math.max(0, job.percent ?? 0));
  const progressLabel =
    job?.status === "downloading"
      ? "下载更新包"
      : job?.status === "installing"
        ? "安装文件"
        : job?.status === "restarting"
          ? "重启服务"
          : "更新";

  return settingsQuery.isLoading ? (
    <div className="space-y-4">
      <Skeleton className="h-40 w-full rounded-panel" />
      <Skeleton className="h-40 w-full rounded-panel" />
      <Skeleton className="h-40 w-full rounded-panel" />
    </div>
  ) : (
    <div className="space-y-4">
      {tab === "common" ? (
        <>
          <SectionCard
            title="网关全局设置"
            description="三端共用，保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <CommonTokenRefreshSwitches />
              <ToggleRow
                label={BOOLEAN_LABELS.stream_heartbeat_failover}
                hint={BOOLEAN_HINTS.stream_heartbeat_failover}
                checked={Boolean(values.stream_heartbeat_failover)}
                onChange={field("stream_heartbeat_failover")}
              />
              <ToggleRow
                label={BOOLEAN_LABELS.stream_smooth}
                hint={BOOLEAN_HINTS.stream_smooth}
                checked={Boolean(values.stream_smooth)}
                onChange={field("stream_smooth")}
              />
            </div>
          </SectionCard>

          <SectionCard
            title="换号重试"
            description="三端共用，保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <NumberField
                label="最多换号次数"
                hint="失败重试换号上限，默认账号数 - 1"
                value={values.account_failover_limit}
                onChange={field("account_failover_limit")}
              />
            </div>
          </SectionCard>

          <SectionCard
            title="账单结算"
            description="上游未返回账单时按模型倍率估算；结算窗口单位 min，轮询间隔单位 s"
          >
            <div className="grid grid-cols-2 gap-3">
              <DurationField
                label="结算窗口"
                baseUnit="s"
                unit="min"
                hint="等待上游账单到账的总时长，超时按估算落账并标 ≈"
                value={values.billing_window_seconds}
                onChange={field("billing_window_seconds")}
              />
              <DurationField
                label="轮询间隔"
                baseUnit="s"
                unit="s"
                hint="查询上游真实账单的间隔；超过结算窗口仍未到账按估算落账"
                value={values.billing_scan_seconds}
                onChange={field("billing_scan_seconds")}
              />
            </div>
          </SectionCard>

          <SectionCard
            title="积分用尽冷却"
            description="账号积分耗尽后的冷却时长，三端分别设置；默认 7 天，保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-3">
              {(["trae", "xhx", "buddy"] as const).map((provider) => {
                const key = `credit_exhausted_cooldown_${provider}`;
                return (
                  <DurationField
                    key={key}
                    label={providerInfo(provider).label}
                    baseUnit="s"
                    unit="h"
                    hint="默认 7 天（168 小时）"
                    value={values[key]}
                    onChange={field(key)}
                  />
                );
              })}
            </div>
          </SectionCard>
        </>
      ) : null}

      {tab === "trae" ? (
        <>
          <div className="flex">
            <SegmentedControl
              value={traeSub}
              onChange={setTraeSub}
              options={TRAE_SUB_TABS}
              ariaLabel="Trae 设置分类"
              size="sm"
            />
          </div>
          {traeSub === "upstream" ? (
          <>
          <SectionCard
            title="上游连接"
            description="保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <TextField
                label="上游地址"
                hint="对话与模型接口域名，留空用官方默认"
                value={values.model_gateway}
                onChange={field("model_gateway")}
              />
              <TextField
                label="认证服务地址"
                hint="登录换票与积分查询域名，留空默认 https://api.trae.cn（账号绑定域名优先）"
                value={values.auth_host}
                onChange={field("auth_host")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="模型与目录"
            description="模型目录与版本码"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <TextField
                label="IDE 版本"
                hint="X-Ide-Version 头；IDE / SOLO / AGENT 通用"
                value={values.ide_version}
                onChange={field("ide_version")}
              />
              <TextField
                label="IDE/SOLO/AGENT版本码"
                hint="IDE / SOLO / AGENT 通道共用版本码（chat_v3 / solo_agent / 目录 / 上传）；改动后自动重拉目录"
                value={values.ide_version_code}
                onChange={field("ide_version_code")}
              />
            </div>
            <div className="mt-3 grid grid-cols-2 gap-3">
              <DurationField
                label="刷新间隔"
                baseUnit="s"
                unit="min"
                hint="后台检查账号令牌剩余时间的间隔"
                value={values.refresh_interval}
                onChange={field("refresh_interval")}
              />
              <DurationField
                label="模型目录缓存"
                baseUnit="s"
                unit="h"
                hint="模型列表快照的复用时长，过期后重新拉取"
                value={values.model_catalog_ttl}
                onChange={field("model_catalog_ttl")}
              />
            </div>
            <div className="mt-3 grid gap-3 md:grid-cols-2">
              {MODEL_RESPONSE_KEYS.map((key) => (
                <ToggleRow
                  key={key}
                  label={BOOLEAN_LABELS[key]}
                  hint={BOOLEAN_HINTS[key]}
                  checked={Boolean(values[key])}
                  onChange={field(key)}
                />
              ))}
            </div>
          </SectionCard>
          </>
          ) : null}

          {traeSub === "accounts" ? (
          <>
          <SectionCard
            title="账号节奏"
            description="全部账号的定时任务与批量刷新均错峰执行：随机顺序，账号间保留间隔与抖动"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <DurationField
                label="账号间隔"
                baseUnit="s"
                unit="s"
                hint="每个账号之间的最小间隔"
                value={values.account_stagger_seconds}
                onChange={field("account_stagger_seconds")}
              />
              <DurationField
                label="随机抖动上限"
                baseUnit="s"
                unit="min"
                hint="在间隔之上额外随机等待"
                value={values.account_jitter_seconds}
                onChange={field("account_jitter_seconds")}
              />
              <DurationField
                label="定时抖动"
                baseUnit="min"
                unit="min"
                hint="定时任务到点后随机延迟上限（min），避免整点集中请求上游"
                value={values.schedule_jitter_minutes}
                onChange={field("schedule_jitter_minutes")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="定时刷新"
            description="令牌续期、保活、积分与目录刷新时刻；留空关闭对应任务"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <DurationField
                label="令牌刷新提前量"
                baseUnit="h"
                unit="h"
                hint="令牌剩余不足此时间才续期；按账号到期时间错开刷新，默认 24"
                value={values.token_refresh_margin_hours}
                onChange={field("token_refresh_margin_hours")}
              />
              <TimeField
                label="账号保活时刻"
                hint="每天此时逐个确认账号状态；留空关闭"
                value={values.keepalive_time}
                onChange={field("keepalive_time")}
              />
              <TextField
                label="积分刷新时刻"
                hint="逗号分隔，如 08:30, 14:30, 20:30；留空关闭"
                value={values.credit_refresh_times}
                onChange={saveCreditTimesStable}
              />
              <TimeField
                label="模型目录刷新时刻"
                hint="每天此时轮换一个账号拉取目录；留空关闭"
                value={values.catalog_refresh_time}
                onChange={field("catalog_refresh_time")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="缓存命中反推"
            description="上游账单不报缓存命中时，用模型倍率与真实积分反推缓存 token；精度越高越准"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <SelectField
                label="反推精度"
                hint="高精度用 credits_by_source 的 5 位小数积分；标准用 2 位小数账单积分；关闭则不反推"
                value={String(values.cached_infer_precision ?? "high")}
                onValueChange={field("cached_infer_precision")}
                options={CACHED_INFER_PRECISION_OPTIONS}
              />
              <NumberField
                label="最低反推积分"
                hint="本次结算积分低于此值时不反推，避免舍入误差放大；0 表示不限制"
                value={values.cached_infer_min_credits}
                onChange={field("cached_infer_min_credits")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="维护状态"
            description="账号定时任务最近一次执行结果"
          >
            <MaintenanceStatusLines status={maintenanceQuery.data} />
          </SectionCard>
          </>
          ) : null}

          {traeSub === "limits" ? (
          <SectionCard
            title="并发与限流"
            description="保存后立即生效；单账号并发修改会覆盖所有账号单独的并发设置"
          >
            <div className="grid grid-cols-2 gap-3">
              <NumberField
                label="单账号并发数"
                hint="同一账号同时处理的请求数，超出排队；保存会覆盖全部 Trae 账号的单独并发限制"
                value={values.default_concurrency}
                onChange={field("default_concurrency")}
              />
              <DurationField
                label="冷却时长"
                baseUnit="s"
                unit="min"
                hint="账号遇到 429 限流、5xx 或网络错误后暂停使用此时长（30 s ~ 24 h）"
                value={values.account_cooldown}
                onChange={field("account_cooldown")}
              />
              <DurationField
                label="首字超时"
                baseUnit="s"
                unit="min"
                hint="超过此时长未收到首字响应则判失败并换号（10 s ~ 600 s）"
                value={values.first_token_timeout}
                onChange={field("first_token_timeout")}
              />
              <DurationField
                label="流式心跳间隔"
                baseUnit="s"
                unit="s"
                hint="流式输出与换号等待时发送心跳的间隔秒数；填 0 按默认 15 秒（不会关闭）"
                value={values.stream_heartbeat}
                onChange={field("stream_heartbeat")}
              />
              <NumberField
                label="最低积分阈值"
                hint="余额低于此值的账号不参与选号（默认 25）；接近闸值时主动换号并压缩上下文，0 不限，未刷新过积分的账号不受限"
                value={values.min_account_credits}
                onChange={field("min_account_credits")}
              />
              <NumberField
                label="单会话消耗占比（%）"
                hint="同一会话在该账号上累计消耗达到其余额此比例后换号，0 表示不按比例换号"
                disabled={values.native_continuation !== false}
                value={values.session_credit_share}
                onChange={field("session_credit_share")}
              />
              <DurationField
                label="会话空闲换号时长"
                baseUnit="s"
                unit="min"
                hint="同一会话超过此时长没有新对话，下次请求改为重新选号（0 不限，默认 30 分钟）"
                disabled={values.native_continuation !== false}
                value={values.account_rotation_idle_seconds}
                onChange={field("account_rotation_idle_seconds")}
              />
              <DurationField
                label="会话粘性时长"
                baseUnit="s"
                unit="h"
                disabled={nativeContinuation}
                hint="会话与账号的绑定关系保留多久；开启「服务端续聊」时跟随续聊时长，不可单独设置"
                value={values.conversation_affinity_ttl}
                onChange={field("conversation_affinity_ttl")}
              />
              <DurationField
                label="会话续聊时长"
                baseUnit="s"
                unit="h"
                disabled={!nativeContinuation}
                hint="服务端历史保留时长，有效期内同一会话只发新消息；关闭「服务端续聊」时不生效。默认 48 小时"
                value={values.native_history_ttl}
                onChange={field("native_history_ttl")}
              />
              <DurationField
                label="原生通道最小间隔"
                baseUnit="s"
                unit="s"
                integerBase={false}
                hint="同一账号已有请求在跑时，新原生请求至少间隔该秒数再发；0 表示不限制（0 ~ 120 s）"
                value={values.native_interval}
                onChange={field("native_interval")}
              />
              <NumberField
                label="原生通道重试次数"
                hint="网络错误、5xx、断流重连及图片上传的重试次数（0 ~ 10）；4011 限流固定重试 1 次不受此项控制"
                value={values.native_retries}
                onChange={field("native_retries")}
              />
            </div>
          </SectionCard>
          ) : null}
        </>
      ) : null}

      {tab === "system" ? (
        <>
          <SectionCard
            title="密码重置"
            description="修改密码后，所有的网关会话将被强制踢出"
          >
            <form onSubmit={changePassword} className="flex flex-wrap items-end gap-3">
              <div className="flex min-w-[180px] flex-1 flex-col gap-1.5">
                <Label htmlFor="current-password">当前密码</Label>
                <Input
                  id="current-password"
                  type="password"
                  autoComplete="current-password"
                  value={currentPassword}
                  onChange={(event) => setCurrentPassword(event.target.value)}
                  placeholder="当前密码"
                />
              </div>
              <div className="flex min-w-[180px] flex-1 flex-col gap-1.5">
                <Label htmlFor="new-password">新密码（至少 8 位）</Label>
                <Input
                  id="new-password"
                  type="password"
                  autoComplete="new-password"
                  value={newPassword}
                  onChange={(event) => setNewPassword(event.target.value)}
                  placeholder="留空则不修改"
                />
              </div>
              <Button type="submit" variant="outline" disabled={passwordPending || !newPassword}>
                {passwordPending ? "更新中…" : "更新密码"}
              </Button>
            </form>
          </SectionCard>
        </>
      ) : null}

      {tab === "trae" ? (
        <>
          {traeSub === "upstream" ? (
          <>
          <SectionCard
            title="行为开关"
            description="保存后作用于新请求（目录预热需重启生效）"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <ToggleRow
                label="V3上游通道"
                hint="固定开启的基础通道；V5 关闭、建流失败或 agent- 通道时使用"
                checked
                onChange={() => {}}
                disabled
                locked
              />
              {BOOLEAN_KEYS.map((key) => (
                <ToggleRow
                  key={key}
                  label={BOOLEAN_LABELS[key]}
                  hint={BOOLEAN_HINTS[key]}
                  action={
                    key === "native_summary_parallel" ? (
                      <IconAction label="设置并行数" onClick={() => setParallelWorkersOpen(true)}>
                        <Settings2 className="h-3.5 w-3.5" />
                      </IconAction>
                    ) : undefined
                  }
                  checked={
                    key === "native_multi_model_continuation"
                      ? values[key] !== false
                      : Boolean(values[key])
                  }
                  onChange={field(key)}
                />
              ))}
            </div>
          </SectionCard>
          <ParallelWorkersDialog
            open={parallelWorkersOpen}
            onOpenChange={setParallelWorkersOpen}
            value={values.native_summary_parallel_workers}
            onSave={field("native_summary_parallel_workers")}
          />
          </>
          ) : null}

          {traeSub === "runtime" ? (
            <>
              <RuntimeInfoSection provider="trae" />
              <ReadonlyConfigSection provider="trae" />
            </>
          ) : null}
          </>
          ) : null}

          {tab === "system" ? (
          <>
          <div id="update-card" className="scroll-mt-20">
          <SectionCard
            title="网关更新"
            description={
              updateInfo?.installer_managed
                ? "由 Many Mouth 安装程序管理更新，请在托盘菜单中检查更新"
                : updateInfo?.self_update_disabled
                  ? "已关闭网页端自更新（TRAE_MOUTH_DISABLE_SELF_UPDATE）"
                  : updateInfo?.disabled
                    ? "未配置更新源，不提供在线更新"
                    : "从 GitHub Release 检查并安装更新"
            }
            actions={
              // 自动更新开关与范围固定在标题右侧：切换时只改状态，不改变卡片布局
              <div className="flex flex-wrap items-center gap-3">
                <label className="flex items-center gap-2 text-13 text-ink">
                  <Switch
                    checked={!installerManaged && Boolean(values.auto_update)}
                    onCheckedChange={(checked) => {
                      if (installerManaged) {
                        toast.info("使用exe部署的网关只允许使用exe程序进行更新");
                        return;
                      }
                      field("auto_update")(checked);
                    }}
                    disabled={autoUpdateDisabled}
                    aria-label="自动更新"
                  />
                  自动更新
                </label>
                <SegmentedControl
                  value={autoUpdateScope}
                  onChange={changeAutoUpdateScopeStable}
                  options={autoUpdateOptions}
                  ariaLabel="自动更新的范围"
                  size="sm"
                />
              </div>
            }
          >
            {updateQuery.isLoading ? (
              <p className="text-13 text-muted">正在检查更新…</p>
            ) : (
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <p className="text-13 text-ink">
                    当前版本{" "}
                    <span className="font-mono">
                      {updateInfo?.current || String(settings.version ?? "—")}
                    </span>
                    {hasUpdate ? (
                      <span className="text-muted">
                        {" → "}
                        <span className="font-mono text-accent">
                          {updateInfo?.latest}
                        </span>
                      </span>
                    ) : null}
                  </p>
                  <p className="mt-1 text-xs text-muted">
                    {updateInfo?.installer_managed
                      ? "由安装程序管理更新"
                      : updateInfo?.self_update_disabled
                      ? "已关闭网页端自更新"
                      : updateInfo?.disabled
                      ? "未配置更新源"
                      : updateInfo?.error
                        ? `检查失败：${updateInfo.error}`
                        : hasUpdate
                          ? "发现新版本"
                          : "已是最新版本"}
                  </p>
                  <p className="mt-1 text-xs text-muted">
                    开启后每小时检查一次，允许范围内自动安装并重启（等待无请求处理时）；大版本请用「一键更新」
                  </p>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setGithubTokenOpen(true)}
                    disabled={Boolean(updateInfo?.self_update_disabled)}
                  >
                    GitHub Token
                  </Button>
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => checkUpdateMutation.mutate()}
                    disabled={
                      checkUpdateMutation.isPending ||
                      jobActive ||
                      Boolean(updateInfo?.disabled) ||
                      Boolean(updateInfo?.self_update_disabled)
                    }
                  >
                    {checkUpdateMutation.isPending ? "检查中…" : "检查更新"}
                  </Button>
                  {updateInfo?.release_url ? (
                    <Button variant="outline" size="sm" asChild>
                      <a
                        href={updateInfo.release_url}
                        target="_blank"
                        rel="noreferrer"
                      >
                        Release
                      </a>
                    </Button>
                  ) : null}
                  <input
                    ref={importInputRef}
                    type="file"
                    accept=".zip,application/zip"
                    className="hidden"
                    onChange={(event) => {
                      const file = event.target.files?.[0];
                      event.target.value = "";
                      if (file) importMutation.mutate(file);
                    }}
                  />
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => importInputRef.current?.click()}
                    disabled={
                      importMutation.isPending ||
                      jobActive ||
                      updateInfo?.self_update_disabled
                    }
                  >
                    {importMutation.isPending ? "上传中…" : "导入安装包"}
                  </Button>
                  {hasUpdate ? (
                    <Button
                      size="sm"
                      className="min-w-[6.5rem]"
                      onClick={() => updateMutation.mutate()}
                      disabled={
                        updateMutation.isPending ||
                        jobActive ||
                        updateInfo?.self_update_disabled
                      }
                    >
                      {updateButtonLabel(job, updateMutation.isPending)}
                    </Button>
                  ) : null}
                </div>
              </div>
            )}
            {jobActive ? (
              <div className="mt-4 space-y-2">
                <div className="flex items-center justify-between text-xs">
                  <span className="text-muted">
                    {progressLabel}
                    {job?.detail ? ` · ${job.detail}` : ""}
                  </span>
                  <span className="font-mono text-ink">{progressPercent}%</span>
                </div>
                <Progress value={progressPercent} />
                <p className="text-xs text-accent">
                  {job?.status === "restarting"
                    ? "更新已安装，服务重启后页面会自动刷新。"
                    : "正在更新，请勿关闭页面。"}
                </p>
              </div>
            ) : null}
            {updateInfo?.notes ? <UpdateNotes notes={updateInfo.notes} /> : null}
            {job?.status === "done" && job.notes && !updateInfo?.notes ? (
              <UpdateNotes notes={job.notes} />
            ) : null}
            {job?.status === "failed" ? (
              <p className="mt-3 text-xs text-danger">
                更新失败：{job.error || "未知原因"}
              </p>
            ) : null}
          </SectionCard>
          </div>
          <GitHubTokenDialog
            open={githubTokenOpen && !updateInfo?.self_update_disabled}
            onOpenChange={setGithubTokenOpen}
          />
          <SectionCard
            title="请求限制"
            description="限制请求体、工具输出和历史上下文大小"
          >
            <div className="grid grid-cols-2 gap-3">
              <NumberField
                label="请求体上限（字节）"
                hint="超过直接拒绝（413）；带多张图片的请求会更大"
                value={values.max_request_bytes}
                onChange={field("max_request_bytes")}
              />
              <NumberField
                label="工具结果最大字符"
                hint="工具返回内容超过此长度时会被截断"
                value={values.tool_result_max_chars}
                onChange={field("tool_result_max_chars")}
              />
              <NumberField
                label="历史最大字符"
                hint="0 = 按模型上下文自动计算"
                value={values.history_max_chars}
                onChange={field("history_max_chars")}
              />
              <NumberField
                label="历史最大消息数（0 = 不限）"
                hint="只保留最近 N 条消息，0 表示不限"
                value={values.history_max_messages}
                onChange={field("history_max_messages")}
              />
            </div>
          </SectionCard>
        </>
      ) : null}
    </div>
  );
});

type XhxConfig = {
  origin: string;
  refresh_days: number;
  cooldown: number;
  account_requests_per_hour: number;
  request_timeout: number;
  request_retries: number;
  auto_renew: boolean;
  max_inflight: number;
  prefer_expiring: boolean;
  min_account_credits: number;
  session_credit_share: number;
  device_heartbeat: boolean;
  runtime_heartbeat: boolean;
  heartbeat_interval: number;
  catalog_refresh_hours: number;
  catalog_refresh_time: string;
  credit_refresh_times: string;
  token_refresh_times: string;
  account_stagger_seconds: number;
  account_jitter_seconds: number;
  schedule_jitter_minutes: number;
  forward_sampling_params: boolean;
  renderer_platform: string;
  renderer_client_version: string;
  renderer_language: string;
};

type XhxConfigResponse = {
  ok: boolean;
  settings?: XhxConfig;
  raw?: XhxConfig;
  config?: XhxConfig;
  restart_required?: string[];
};

type TokenRefreshBackend = "trae" | "xhx" | "buddy";

// 三个后端的令牌自动刷新开关统一放在通用设置，分别写回各自后端的设置接口。
const CommonTokenRefreshSwitches = memo(function CommonTokenRefreshSwitches() {
  const queryClient = useQueryClient();
  const traeQuery = useQuery({
    queryKey: ["admin", "settings", "trae"],
    queryFn: () => apiGet<SettingsResponse>("/common/settings"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const xhxQuery = useQuery({
    queryKey: ["admin", "xhx", "config"],
    queryFn: () => apiGet<XhxConfigResponse>("/xhx/config"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const buddyQuery = useQuery({
    queryKey: BUDDY_SETTINGS_QUERY_KEY,
    queryFn: () => apiGet<BuddySettingsData>("/buddy/settings"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const traeSettings = {
    ...(traeQuery.data?.raw ?? {}),
    ...(traeQuery.data?.settings ?? {}),
  } as Record<string, unknown>;
  const xhxSettings = (xhxQuery.data?.settings ?? xhxQuery.data?.config ?? {}) as Record<string, unknown>;
  const buddySettings = (buddyQuery.data?.settings ?? {}) as Record<string, unknown>;

  const saveMutation = useMutation({
    mutationFn: ({ backend, enabled }: { backend: TokenRefreshBackend; enabled: boolean }) => {
      if (backend === "trae") {
        return apiPatch<SettingsResponse>("/common/settings", {
          values: { token_refresh_enabled: enabled },
        });
      }
      if (backend === "xhx") {
        return apiPatch<XhxConfigResponse>("/xhx/config", { values: { auto_renew: enabled } });
      }
      return apiPatch<BuddySettingsData>("/buddy/settings", {
        values: { token_refresh_enabled: enabled },
      });
    },
    onMutate: ({ backend, enabled }) => {
      if (backend === "trae") {
        queryClient.setQueryData<SettingsResponse>(["admin", "settings", "trae"], (prev) => {
          if (!prev) return prev;
          const patch = (record?: Record<string, unknown>) =>
            record ? { ...record, token_refresh_enabled: enabled } : record;
          return { ...prev, settings: patch(prev.settings), raw: patch(prev.raw) };
        });
        return;
      }
      if (backend === "xhx") {
        queryClient.setQueryData<XhxConfigResponse>(["admin", "xhx", "config"], (prev) => {
          if (!prev) return prev;
          const patch = (config?: XhxConfig) =>
            config ? { ...config, auto_renew: enabled } : config;
          return { ...prev, settings: patch(prev.settings), config: patch(prev.config) };
        });
        return;
      }
      queryClient.setQueryData<BuddySettingsData>(BUDDY_SETTINGS_QUERY_KEY, (prev) => {
        if (!prev) return prev;
        return {
          ...prev,
          settings: { ...(prev.settings ?? {}), token_refresh_enabled: enabled },
        };
      });
    },
    onError: (error, variables) => {
      toast.error(errorMessage(error));
      if (variables.backend === "trae") {
        void queryClient.invalidateQueries({ queryKey: ["admin", "settings", "trae"] });
      } else if (variables.backend === "xhx") {
        void queryClient.invalidateQueries({ queryKey: ["admin", "xhx", "config"] });
      } else {
        void queryClient.invalidateQueries({ queryKey: BUDDY_SETTINGS_QUERY_KEY });
      }
    },
  });

  const options = [
    {
      backend: "trae" as const,
      label: "Trae 令牌自动刷新",
      hint: "关闭后不自动续期；多端同登可关避免互踢（过期需重导）",
      checked: Boolean(traeSettings.token_refresh_enabled),
      loading: traeQuery.isLoading,
    },
    {
      backend: "xhx" as const,
      label: "Xhx 令牌自动刷新",
      hint: "关闭后不自动续期，手动刷新不受影响",
      checked: Boolean(xhxSettings.auto_renew),
      loading: xhxQuery.isLoading,
    },
    {
      backend: "buddy" as const,
      label: "Buddy 令牌自动刷新",
      hint: "关闭后不自动续期，手动刷新不受影响",
      checked: Boolean(buddySettings.token_refresh_enabled),
      loading: buddyQuery.isLoading,
    },
  ];
  return (
    <>
      {options.map((item) => (
        <ToggleRow
          key={item.backend}
          label={item.label}
          hint={item.hint}
          checked={item.checked}
          disabled={item.loading || saveMutation.isPending}
          onChange={(enabled) => saveMutation.mutate({ backend: item.backend, enabled })}
        />
      ))}
    </>
  );
});

const XHX_BEHAVIOR_TOGGLES = [
  { key: "device_heartbeat", label: "设备心跳", hint: "上报可信设备心跳，与官方桌面端一致" },
  { key: "runtime_heartbeat", label: "运行时心跳", hint: "定时向官方发送运行时心跳，模拟客户端在线状态" },
  { key: "prefer_expiring", label: "临期积分优先", hint: "新对话优先选用 7 天内有过期积分的账号" },
  { key: "forward_sampling_params", label: "转发采样参数", hint: "向官方转发 temperature / top_p / stop / tool_choice 等采样与工具参数；默认关闭" },
] as const;

const XHX_NUMERIC_KEYS = [
  "min_account_credits",
  "session_credit_share",
  "catalog_refresh_hours",
  "heartbeat_interval",
  "account_stagger_seconds",
  "account_jitter_seconds",
  "schedule_jitter_minutes",
  "refresh_days",
  "request_timeout",
  "cooldown",
  "max_inflight",
  "request_retries",
  "account_requests_per_hour",
] as const;

const XhxSettingsPanel = memo(function XhxSettingsPanel({ onSavingChange }: { onSavingChange?: (saving: boolean) => void }) {
  const [values, setValues] = useState<Record<string, unknown>>({});
  const [subTab, setSubTab] = useState<XhxSubTab>("upstream");
  const timers = useRef<Record<string, number>>({});

  const query = useQuery({
    queryKey: ["admin", "xhx", "config"],
    queryFn: () => apiGet<XhxConfigResponse>("/xhx/config"),
    staleTime: 30_000,
    refetchOnWindowFocus: false,
  });
  const maintenanceQuery = useQuery({
    queryKey: ["admin", "maintenance", "xhx"],
    queryFn: () => apiGet<MaintenanceStatus>("/xhx/maintenance"),
    refetchInterval: 60_000,
    refetchOnWindowFocus: false,
  });

  const config = useMemo(
    () => (query.data?.settings ?? query.data?.config ?? {}) as Record<string, unknown>,
    [query.data],
  );

  useEffect(() => {
    setValues(config);
  }, [config]);

  useEffect(
    () => () => {
      Object.values(timers.current).forEach((timer) => window.clearTimeout(timer));
    },
    [],
  );

  const saveMutation = useMutation({
    mutationFn: ({ key, value }: { key: string; value: unknown }) =>
      apiPatch<XhxConfigResponse>("/xhx/config", { values: { [key]: value } }),
    onSuccess: (data, variables) => {
      const next = data.settings ?? data.config;
      const actual = next?.[variables.key as keyof XhxConfig];
      setValues((current) => {
        if (actual === undefined || current[variables.key] !== variables.value) {
          return current;
        }
        return { ...current, [variables.key]: actual };
      });
    },
    onError: (error) => {
      toast.error(errorMessage(error));
      void query.refetch();
    },
  });

  useEffect(() => {
    onSavingChange?.(saveMutation.isPending);
  }, [onSavingChange, saveMutation.isPending]);
  useEffect(() => () => onSavingChange?.(false), [onSavingChange]);

  function setField(key: string, value: unknown) {
    const currentTimer = timers.current[key];
    if (currentTimer) window.clearTimeout(currentTimer);
    if ((XHX_NUMERIC_KEYS as readonly string[]).includes(key)) {
      if (typeof value !== "number" || !Number.isFinite(value)) return;
    }
    setValues((current) => ({ ...current, [key]: value }));
    if (typeof value === "boolean") {
      delete timers.current[key];
      saveMutation.mutate({ key, value });
      return;
    }
    if (key === "origin") {
      const text = String(value).trim();
      if (!/^https?:\/\/.+/.test(text)) return;
    }
    if (key === "points_refresh_time" && !TIME_PART.test(String(value))) {
      return;
    }
    if (key === "credit_refresh_times" || key === "token_refresh_times") {
      const text = String(value).trim();
      // 留空表示关闭；非空时必须每项都是 HH:MM，全部写合法了才保存
      if (text && splitTimes(text) === null) return;
    }
    if (key === "catalog_refresh_time" && String(value) !== "" && !TIME_PART.test(String(value))) {
      return;
    }
    timers.current[key] = window.setTimeout(() => {
      delete timers.current[key];
      saveMutation.mutate({ key, value });
    }, 800);
  }
  const field = useFieldHandlers(setField);

  return query.isLoading ? (
    <div className="space-y-4">
      <Skeleton className="h-40 w-full rounded-panel" />
      <Skeleton className="h-40 w-full rounded-panel" />
    </div>
  ) : (
    <div className="space-y-4">
      <div className="flex">
        <SegmentedControl
          value={subTab}
          onChange={setSubTab}
          options={XHX_SUB_TABS}
          ariaLabel="Xhx 设置分类"
          size="sm"
        />
      </div>
      {subTab === "upstream" ? (
        <>
          <SectionCard
            title="上游连接"
            description="地址修改后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <TextField
                label="上游地址"
                hint="Xhx API 基地址，须以 http:// 或 https:// 开头；修改后立即生效"
                value={values.origin}
                onChange={field("origin")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="模型与目录"
            description="模型目录刷新周期"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <DurationField
                label="模型目录缓存"
                baseUnit="h"
                unit="h"
                integerBase={false}
                hint="模型目录快照复用时长，过期后重新拉取（1 ~ 168 h）"
                value={values.catalog_refresh_hours}
                onChange={field("catalog_refresh_hours")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="行为开关"
            description="保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              {XHX_BEHAVIOR_TOGGLES.map((item) => (
                <ToggleRow
                  key={item.key}
                  label={item.label}
                  hint={item.hint}
                  checked={Boolean(values[item.key])}
                  onChange={field(item.key)}
                />
              ))}
            </div>
            <div className="mt-3 grid gap-3 md:grid-cols-2">
              <DurationField
                label="设备心跳间隔"
                baseUnit="s"
                unit="min"
                integerBase={false}
                hint="上报可信设备心跳的周期（0.5 ~ 5 min）"
                value={values.heartbeat_interval}
                onChange={field("heartbeat_interval")}
              />
            </div>
          </SectionCard>
          <SectionCard
            title="客户端标识（高级）"
            description="模拟官方客户端身份与版本头；留空使用默认；保存后立即生效"
          >
            <div className="grid gap-3 md:grid-cols-2">
              <TextField
                label="渲染平台"
                hint="默认 desktop-windows"
                value={values.renderer_platform}
                onChange={field("renderer_platform")}
              />
              <TextField
                label="客户端版本"
                hint="默认 1.3.7"
                value={values.renderer_client_version}
                onChange={field("renderer_client_version")}
              />
              <TextField
                label="语言"
                hint="留空则不发送该头（官方实测默认不带）"
                value={values.renderer_language}
                onChange={field("renderer_language")}
              />
            </div>
          </SectionCard>
        </>
      ) : null}
            {subTab === "accounts" ? (
            <>
            <SectionCard
              title="账号节奏"
              description="全部账号的定时任务与批量刷新均错峰执行：随机顺序，账号间保留间隔与抖动"
            >
              <div className="grid gap-3 md:grid-cols-2">
                <DurationField
                  label="账号间隔"
                  baseUnit="s"
                  unit="s"
                  hint="每个账号之间的最小间隔"
                  value={values.account_stagger_seconds}
                  onChange={field("account_stagger_seconds")}
                />
                <DurationField
                  label="随机抖动上限"
                  baseUnit="s"
                  unit="min"
                  hint="在间隔之上额外随机等待"
                  value={values.account_jitter_seconds}
                  onChange={field("account_jitter_seconds")}
                />
                <DurationField
                  label="定时抖动"
                  baseUnit="min"
                  unit="min"
                  hint="定时任务到点后随机延迟上限（min），避免整点集中请求上游"
                  value={values.schedule_jitter_minutes}
                  onChange={field("schedule_jitter_minutes")}
                />
              </div>
            </SectionCard>
            <SectionCard
              title="定时刷新"
              description="令牌续期、积分与目录刷新时刻；留空关闭对应任务"
            >
              <div className="grid gap-3 md:grid-cols-2">
                <DurationField
                  label="令牌刷新提前量"
                  baseUnit="days"
                  unit="h"
                  integerBase={false}
                  hint="令牌剩余不足此时间才续期（24 ~ 8760 h）"
                  value={values.refresh_days}
                  onChange={field("refresh_days")}
                />
                <TextField
                  label="令牌刷新时刻"
                  hint="逗号分隔，如 09:00, 21:00；需开启「Xhx 令牌自动刷新」；留空关闭"
                  value={values.token_refresh_times}
                  onChange={field("token_refresh_times")}
                />
                <TextField
                  label="积分刷新时刻"
                  hint="逗号分隔，如 10:00；留空关闭"
                  value={values.credit_refresh_times}
                  onChange={field("credit_refresh_times")}
                />
                <TimeField
                  label="模型目录刷新时刻"
                  hint="每天此时轮换一个账号拉取目录；留空关闭"
                  value={values.catalog_refresh_time}
                  onChange={field("catalog_refresh_time")}
                />
              </div>
            </SectionCard>
            <SectionCard
              title="维护状态"
              description="账号定时任务最近一次执行结果"
            >
              <MaintenanceStatusLines status={maintenanceQuery.data} showTokenEndpoints={false} />
            </SectionCard>
            </>
            ) : null}

            {subTab === "limits" ? (
            <SectionCard
              title="并发与限流"
              description="账号并发、冷却、积分阈值、请求超时与重试"
            >
              <div className="grid gap-3 md:grid-cols-2">
                <NumberField
                  label="单账号并发数"
                  hint="同一账号同时处理的请求数，超出排队；0 表示不限（0 ~ 20）"
                  value={values.max_inflight}
                  onChange={field("max_inflight")}
                />
                <DurationField
                  label="冷却时长"
                  baseUnit="s"
                  unit="min"
                  integerBase={false}
                  hint="账号失败或被限流后，此时长内不接新请求，按指数退避（30 s ~ 60 min）"
                  value={values.cooldown}
                  onChange={field("cooldown")}
                />
                <NumberField
                  label="最低积分阈值"
                  hint="可用积分低于此值的账号不接新请求；0 表示不限，未刷新过积分的账号不受限"
                  value={values.min_account_credits}
                  onChange={field("min_account_credits")}
                />
                <NumberField
                  label="单会话消耗占比（%）"
                  hint="单会话消耗达到账号余额此比例后可换号，0 表示不换"
                  value={values.session_credit_share}
                  onChange={field("session_credit_share")}
                />
                <DurationField
                  label="请求超时"
                  baseUnit="s"
                  unit="min"
                  integerBase={false}
                  hint="单次上游请求最长等待时间（10 s ~ 60 min）"
                  value={values.request_timeout}
                  onChange={field("request_timeout")}
                />
                <NumberField
                  label="请求重试次数"
                  hint="上游网络错误或 5xx 时的重试次数（0 ~ 5）"
                  value={values.request_retries}
                  onChange={field("request_retries")}
                />
                <NumberField
                  label="单账号每小时请求上限"
                  hint="滚动 60 分钟单账号请求上限，0 表示不限（0 ~ 50，默认 45）"
                  value={values.account_requests_per_hour}
                  onChange={field("account_requests_per_hour")}
                />
              </div>
            </SectionCard>
            ) : null}

      {subTab === "runtime" ? (
        <>
          <RuntimeInfoSection provider="xhx" />
          <ReadonlyConfigSection provider="xhx" />
        </>
      ) : null}
    </div>
  );
});

const BOOLEAN_LABELS: Record<string, string> = {
  reasoning_as_content: "推理内容回退正文",
  models_list_ide: "模型列表包含 IDE",
  models_list_solo: "模型列表包含 SOLO",
  models_list_agent: "模型列表包含 AGENT",
  models_merge_channels: "合并所有通道模型",
  native_v5: "V5上游通道",
  native_continuation: "服务端续聊",
  native_multi_model_continuation: "多模型续聊",
  native_summary_parallel: "分段压缩并行",
  prewarm_catalogs: "模型目录预热",
  stream_heartbeat_failover: "间隔心跳保活",
  stream_smooth: "流式输出平滑",
  prefer_expiring_credits: "临期积分优先",
};

const BOOLEAN_HINTS: Record<string, string> = {
  reasoning_as_content: "整轮无正文且无工具调用时，把推理内容作为正文输出",
  models_list_ide: "关闭后 /v1/models 不返回 ide- 前缀的模型；手写 ide- 仍可调用",
  models_list_solo: "开启后 /v1/models 追加 solo- 前缀的 SOLO 模型（含独占的 auto 档）",
  models_list_agent: "关闭后 /v1/models 不返回 agent- 前缀的模型；手写 agent- 仍可调用",
  models_merge_channels: "共有模型合并为 trae- 前缀（固定走 IDE），独有保留 ide- / solo-；手写前缀仍可调用",
  native_v5: "默认关闭（V5 通道不稳定）；开启后优先走 V5，建流失败回退 V3，超长直接报错；agent- 固定走 V3",
  native_continuation: "只发新消息续用服务端历史，续不上回退全量重放；关闭后按空闲时长换号",
  native_multi_model_continuation: "开启后切换模型保留服务端上下文，关闭后切换模型重新全量重放",
  native_summary_parallel: "开启后分段压缩按点左边按钮设置的并行数并发执行；关闭后按顺序逐个压缩（默认）",
  prewarm_catalogs: "启动时若模型目录缺失或过期，后台自动拉取一次（重启生效）",
  stream_heartbeat_failover: "换号等待时发送心跳，避免客户端超时",
  stream_smooth: "流式分片匀速下发，首字即发、结束前排空",
  prefer_expiring_credits: "新对话优先选用 7 天内有过期积分的账号",
};

const NumberField = memo(function NumberField({
  label,
  hint,
  value,
  onChange,
  disabled = false,
}: {
  label: string;
  hint?: string;
  value: unknown;
  onChange: (value: number | undefined) => void;
  disabled?: boolean;
}) {
  // 输入框保留原始文本：受控回填成 Number 会把「0.」变成「0」，小数点打不进去
  const [text, setText] = useState(
    value === undefined || value === null ? "" : String(value),
  );
  const lastValue = useRef(value);
  useEffect(() => {
    if (value !== lastValue.current) {
      lastValue.current = value;
      setText(value === undefined || value === null ? "" : String(value));
    }
  }, [value]);
  const handle = (raw: string) => {
    const clean = raw.replace(/[^\d.-]/g, "");
    setText(clean);
    // 允许「0.」「-.」这类还没输完的中间状态；空值与非法值通知父组件取消待保存请求
    if (
      clean === "" ||
      clean === "-" ||
      clean === "." ||
      clean === "-." ||
      clean.endsWith(".")
    ) {
      onChange(undefined);
      return;
    }
    const parsed = Number(clean);
    if (Number.isFinite(parsed)) {
      lastValue.current = parsed;
      onChange(parsed);
    } else {
      onChange(undefined);
    }
  };
  return (
    <FormField label={label} hint={hint}>
      <Input
        inputMode="decimal"
        value={text}
        disabled={disabled}
        onChange={(event) => handle(event.target.value)}
      />
    </FormField>
  );
});

// 时长输入：后端仍按原单位存取，界面按 baseUnit -> unit 换算后展示和回填。
const DurationField = memo(function DurationField({
  label,
  hint,
  baseUnit,
  unit,
  integerBase = true,
  value,
  onChange,
  disabled = false,
}: {
  label: string;
  hint?: string;
  baseUnit: DurationBaseUnit;
  unit: DurationUnit;
  integerBase?: boolean;
  value: unknown;
  onChange: (value: number | undefined) => void;
  disabled?: boolean;
}) {
  const displayValue =
    typeof value === "number" && Number.isFinite(value)
      ? roundDuration((value * DURATION_BASE_SECONDS[baseUnit]) / DURATION_SECONDS[unit])
      : value;
  return (
    <NumberField
      label={`${label}（${unit}）`}
      hint={hint}
      disabled={disabled}
      value={displayValue}
      onChange={(next) => {
        if (next === undefined) {
          onChange(undefined);
          return;
        }
        const converted = (next * DURATION_SECONDS[unit]) / DURATION_BASE_SECONDS[baseUnit];
        onChange(integerBase ? Math.round(converted) : roundDuration(converted));
      }}
    />
  );
});

const TextField = memo(function TextField({
  label,
  hint,
  value,
  onChange,
}: {
  label: string;
  hint?: string;
  value: unknown;
  onChange: (value: string) => void;
}) {
  return (
    <FormField label={label} hint={hint}>
      <Input
        value={value === undefined || value === null ? "" : String(value)}
        onChange={(event) => onChange(event.target.value)}
      />
    </FormField>
  );
});

const TimeField = memo(function TimeField({
  label,
  hint,
  value,
  onChange,
}: {
  label: string;
  hint?: string;
  value: unknown;
  onChange: (value: string) => void;
}) {
  return (
    <FormField label={label} hint={hint}>
      <Input
        type="time"
        value={value === undefined || value === null ? "" : String(value)}
        onChange={(event) => onChange(event.target.value)}
      />
    </FormField>
  );
});

const TIME_PART = /^([01]\d|2[0-3]):[0-5]\d$/;

/** 拆出多个时刻；返回 null 表示还有没写完整的项。 */
function splitTimes(value: string): string[] | null {
  const parts = value
    .trim()
    .split(/[,，;；\s]+/)
    .filter(Boolean);
  return parts.every((part) => TIME_PART.test(part)) ? parts : null;
}

function describeNext(job: MaintenanceJob, idle = "未设定"): string {
  if (job.running) return "进行中…";
  if (job.next_run) return formatClock(job.next_run);
  return idle;
}

function describeResult(job: MaintenanceJob): {
  time: string;
  ok: string;
  failed: string;
  skipped: string;
  failedCount: number;
} {
  const last = job.last;
  if (!last) {
    return { time: "未运行", ok: "—", failed: "—", skipped: "—", failedCount: 0 };
  }
  return {
    time: formatClock(last.finished),
    ok: String(last.ok),
    failed: String(last.failed),
    skipped: String(last.skipped),
    failedCount: last.failed,
  };
}

const MaintenanceStatusLines = memo(function MaintenanceStatusLines({
  status,
  showTokenEndpoints = true,
}: {
  status?: MaintenanceStatus;
  showTokenEndpoints?: boolean;
}) {
  if (!status) {
    return <p className="mt-4 text-xs text-muted">正在读取账号维护状态…</p>;
  }
  const { jobs, safety, endpoints, invalid_times: invalid } = status;
  const errors = [
    invalid.keepalive_time
      ? "账号保活时刻格式无效，任务已停用；请改成 HH:MM 或留空"
      : "",
    invalid.credit_refresh_times
      ? "积分刷新时刻格式无效，任务已停用；请写成 HH:MM，多个用逗号隔开"
      : "",
    invalid.catalog_refresh_time
      ? "模型目录刷新时刻格式无效，任务已停用；请改成 HH:MM 或留空"
      : "",
  ].filter(Boolean);
  // 只展示该后端实际提供的任务，xhx / buddy 不返回 trae 专属的保活、巡检与兜底任务
  const displayJobs: { key: string; label: string; idle?: string }[] = [
    { key: "token", label: "令牌刷新", idle: "按到期时间" },
    { key: "keepalive", label: "账号保活" },
    { key: "login", label: "登录态巡检" },
    { key: "credits", label: "积分刷新" },
    { key: "catalogs", label: "模型目录" },
  ];
  const rows: { label: string; job: MaintenanceJob; idle?: string }[] = [];
  for (const item of displayJobs) {
    const job = jobs[item.key];
    if (!job) continue;
    rows.push({ label: item.label, job, idle: item.idle });
    if (item.key === "token" && (safety.next_run || safety.last)) {
      rows.push({
        label: "令牌兜底",
        job: {
          ...job,
          slots: ["hourly"],
          next_run: safety.next_run,
          running: false,
          last: safety.last,
        },
      });
    }
  }
  const footerText = [
    status.catalog_account
      ? `模型目录由 ${status.catalog_account.label} 拉取`
      : "",
    showTokenEndpoints
      ? `令牌刷新接口 ${endpoints.native} 原生 · ${endpoints.legacy} 旧接口 · ${endpoints.unknown} 待判断`
      : "",
  ]
    .filter(Boolean)
    .join("；");
  return (
    <div>
      {errors.length ? (
        <div className="mb-3 space-y-1">
          {errors.map((text) => (
            <p key={text} className="text-xs text-danger">
              {text}
            </p>
          ))}
        </div>
      ) : null}
      <div className="overflow-hidden rounded-tile border border-border bg-border">
        {/* 一行放两件任务，底部说明与任务网格对齐；用 1px 间隙画线，奇偶行数都不会缺边 */}
        <div className="grid gap-px bg-border lg:grid-cols-2">
          {rows.map(({ label, job, idle }, index) => {
            const result = describeResult(job);
            const spanFull = rows.length % 2 === 1 && index === rows.length - 1;
            return (
              <div
                key={label}
                className={cn(
                  "flex items-center gap-3 bg-card px-4 py-2.5",
                  spanFull && "lg:col-span-2",
                )}
              >
                <span className="w-20 shrink-0 text-xs font-medium text-ink">
                  {label}
                </span>
                <span className="min-w-0 flex-1 text-xs text-muted tabular-nums">
                  <span className="block truncate">
                    下次 {describeNext(job, idle)}
                  </span>
                  <span className="block truncate">上次 {result.time}</span>
                </span>
                <span className="flex shrink-0 items-center gap-2.5 text-xs tabular-nums">
                  <span className={cn(result.ok !== "0" ? "text-success" : "text-muted")}>
                    成功 {result.ok}
                  </span>
                  <span
                    className={cn(
                      result.failedCount > 0 ? "text-danger" : "text-muted",
                    )}
                  >
                    失败 {result.failed}
                  </span>
                  <span className="text-muted">跳过 {result.skipped}</span>
                </span>
              </div>
            );
          })}
          {footerText ? (
            <div className="flex items-center bg-card px-4 py-2.5 text-xs text-muted lg:col-span-2">
              <span className="min-w-0 leading-relaxed">{footerText}</span>
            </div>
          ) : null}
        </div>
      </div>
    </div>
  );
});

const ToggleRow = memo(function ToggleRow({
  label,
  hint,
  checked,
  onChange,
  disabled = false,
  locked = false,
  action,
}: {
  label: string;
  hint: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
  disabled?: boolean;
  locked?: boolean;
  action?: React.ReactNode;
}) {
  return (
    <div
      className={cn(
        "flex items-center justify-between gap-3 rounded-tile border border-border bg-canvas px-3 py-2.5",
        disabled && !locked && "opacity-50",
      )}
    >
      <div>
        <p className={cn("text-13", disabled && !locked ? "text-muted" : "text-ink")}>{label}</p>
        <p className="mt-0.5 text-xs text-muted">{hint}</p>
      </div>
      <div className="flex shrink-0 items-center gap-1.5">
        {action}
        <Switch
          checked={checked}
          onCheckedChange={onChange}
          disabled={disabled}
          aria-disabled={disabled}
        />
      </div>
    </div>
  );
});

function InfoTile({ label, value, wrap = false }: { label: string; value: React.ReactNode; wrap?: boolean }) {
  return (
    <div className="rounded-tile bg-canvas p-3">
      <p className="text-xs text-muted">{label}</p>
      <p className={cn("mt-1 text-13 font-medium text-ink", wrap ? "break-all" : "truncate")}>{value}</p>
    </div>
  );
}

