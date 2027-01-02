import {
  memo,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ComponentType,
  type ReactNode,
} from "react";
import { flushSync } from "react-dom";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Activity,
  ArrowLeftRight,
  CalendarCheck,
  CheckCircle2,
  CircleAlert,
  Coins,
  Dices,
  Download,
  FileJson,
  Fingerprint,
  Flame,
  FolderInput,
  FolderOutput,
  Gift,
  GripVertical,
  Keyboard,
  Layers,
  List,
  ListChecks,
  LoaderCircle,
  Pencil,
  Plane,
  Plus,
  Power,
  RefreshCw,
  ScrollText,
  Search,
  ShieldCheck,
  Snowflake,
  TicketCheck,
  Trash2,
  UserRound,
  Wrench,
} from "lucide-react";
import { toast } from "sonner";
import {
  apiDelete,
  apiGet,
  apiPatch,
  apiPost,
  errorMessage,
  queryString,
} from "../lib/api";
import { useProviderFilter } from "../lib/provider-context";
import { matchesProvider, providerInfo } from "../lib/providers";
import type {
  Account,
  AccountListResponse,
  AccountPool,
  CheckinAutoStatus,
  CreditSummary,
  PoolListResponse,
} from "../lib/types";
import {
  accountDisplayName,
  daysUntil,
  formatClock,
  formatNumber,
  formatRemaining,
  formatTime,
} from "../lib/format";
import { cn } from "../lib/cn";
import {
  CHECKIN_TIME_PATTERN,
  formatCheckinTimes,
  manualCheckinSleep,
  parseCheckinTimes,
} from "../lib/checkin";
import { XhxAddAccountDialog } from "../backends/xhx/xhx-add-account-dialog";
import { XhxCheckinDialog } from "../backends/xhx/xhx-checkin-dialog";
import { XhxDeviceBindDialog } from "../backends/xhx/xhx-device-bind-dialog";
import { BuddyAddAccountDialog } from "../backends/buddy/buddy-add-account-dialog";
import { describeAccountReason, extractErrorCode } from "../lib/error-codes";
import { PoolManageDialog } from "./pool-manage-dialog";
import { Badge, Progress } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { CopyButton } from "../components/ui/copy-button";
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  SheetContent,
} from "../components/ui/dialog";
import {
  EmptyState,
  ExportAccountsDialog,
  PageHeader,
  PoolPicker,
  StatusBadge,
  resolveStatus,
  type ExportAccountsResult,
  type StatusTone,
} from "../components/patterns";
import { Hint } from "../components/ui/hint";
import { IconAction } from "../components/ui/icon-action";
import { Input } from "../components/ui/input";
import { Label } from "../components/ui/label";
import { Switch } from "../components/ui/switch";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "../components/ui/select";
import { TableSkeleton } from "../components/ui/skeleton";
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from "../components/ui/tooltip";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "../components/ui/table";

// 积分接口按账号给出的那一行
type CreditRow = {
  account_id: string;
  balance: number | null;
  used_today?: number;
  /** 临期权益包（页面按 7 天内提醒） */
  expiring?: { name: string; remaining: number; expire_at: number }[];
};
type ImportCode = {
  ok: boolean;
  code: string;
  expires_at: number;
  relay: string;
  bundle_url: string;
  oneclick_url: string;
  command: string;
};

// 拖拽排序的视觉状态：dy 是被拖动行相对原位的位移，其余行按 to 让位
type AccountDragView = {
  id: string;
  from: number;
  to: number;
  dy: number;
  height: number;
};

// 名称列与操作列等宽，其余六列平分剩下的宽度。
// 固定布局表格不解析「百分比 ± 像素」的写法，这里只能用纯百分比。
const WIDE_COLUMN_WIDTH = "17.9%";
const SHARED_COLUMN_WIDTH = "10.7%";
const ACCOUNT_COLUMNS: { label: string; width?: string }[] = [
  { label: "名称", width: WIDE_COLUMN_WIDTH },
  { label: "权限", width: SHARED_COLUMN_WIDTH },
  { label: "备注", width: SHARED_COLUMN_WIDTH },
  { label: "UID", width: SHARED_COLUMN_WIDTH },
  { label: "状态", width: SHARED_COLUMN_WIDTH },
  { label: "积分余额", width: SHARED_COLUMN_WIDTH },
  { label: "有效期", width: SHARED_COLUMN_WIDTH },
  { label: "操作", width: WIDE_COLUMN_WIDTH },
];

function buddyAccountTypeLabel(type?: string) {
  switch (type) {
    case "personal":
      return "个人";
    case "enterprise":
      return "企业";
    default:
      return type || "";
  }
}

function accountColumnsFor(provider: string) {
  // 第二列按后端换标签：xhx 显示登录方式，buddy 显示账号类型；其余列各后端一致。
  const secondLabel = provider === "xhx" ? "登录方式" : provider === "buddy" ? "账号类型" : "";
  if (!secondLabel) return ACCOUNT_COLUMNS;
  return ACCOUNT_COLUMNS.map((column) =>
    column.label === "权限" ? { ...column, label: secondLabel } : column,
  );
}

function renewLabel(account: Account) {
  if (account.renew === undefined) return "—";
  if (!account.renew) return "不可续期";
  if (account.has_password) return "可续期（密码登录）";
  if (account.has_refresh_token) return "可续期（refresh）";
  return "可续期";
}

function loginMethodLabel(method?: string) {
  switch (method) {
    case "password":
      return "密码登录";
    case "sms":
      return "短信登录";
    case "wechat":
      return "微信扫码";
    case "import":
      return "导入账号";
    default:
      return method || "";
  }
}

const STATUS_OPTIONS = [
  { value: "all", label: "全部" },
  { value: "normal", label: "正常" },
  { value: "abnormal", label: "异常" },
  { value: "checkin_only", label: "仅签到" },
  { value: "disabled", label: "停用" },
  { value: "invalid", label: "失效" },
];

const LOGIN_METHOD_OPTIONS = [
  { value: "all", label: "全部登录方式" },
  { value: "password", label: "密码登录" },
  { value: "sms", label: "短信登录" },
  { value: "wechat", label: "微信扫码" },
  { value: "import", label: "导入账号" },
];

// 账号池下拉的三个固定选项；其余选项是各个池，值就是池 id
const POOL_ALL = "all";
const POOL_NONE = "none";
const POOL_NEW = "new";

const QUOTA_EXHAUSTED_CODES = [
  "14001", "14002", "14012", "14013", "14014", "14018",
  "14022", "14023", "14024", "14016", "14017", "4008", "1008",
];
const QUOTA_EXHAUSTED_TEXT =
  /额度(已)?(用尽|耗尽|不足|用完)|积分(已)?(用尽|耗尽|不足|用完)|余额(已)?(用尽|耗尽|不足|用完)|quota[ _-]?(balance[ _-]?)?exhausted|exceeded the quota|insufficient (credit|quota|points|balance)|no credit|credit exhausted|balance exhausted/i;

// isQuotaExhaustedAccount 判断账号是否因额度/积分耗尽进入停用或冷却。
// 额度耗尽按停用保存并带冷却到期时间；手动停用没有到期时间。
function isQuotaExhaustedAccount(account: Account): boolean {
  const reason = account.status_reason || "";
  const code = extractErrorCode(reason);
  if (code !== "" && QUOTA_EXHAUSTED_CODES.includes(code.toUpperCase())) return true;
  if (QUOTA_EXHAUSTED_TEXT.test(reason)) return true;
  return (
    account.status === "disabled" &&
    Boolean(account.cooldown_until && account.cooldown_until > 0)
  );
}

type PoolDisableMode = "checkin_only" | "full";

// poolDisableModeOf 返回账号所在号池的停用方式：checkin_only=仅签到停用，full=完整停用，未停用为 null。
function poolDisableModeOf(
  account: Account,
  disabledPoolModes: Map<string, PoolDisableMode>,
): PoolDisableMode | null {
  return account.pool_id ? (disabledPoolModes.get(account.pool_id) ?? null) : null;
}

// effectiveAccountHealth 在账号自身状态之上叠加号池停用：完整停用的号池让池内正常账号显示为停用。
function effectiveAccountHealth(
  account: Account,
  poolMode: PoolDisableMode | null,
): AccountHealth {
  if (poolMode === "full" && account.status === "active") {
    return {
      key: "disabled",
      label: "停用",
      detail: "该账号停用由号池管理",
      tone: "warning",
    };
  }
  return accountHealth(account);
}

// formatCooldownRemaining 把 cooldown_until（unix 秒）格式化为冷却倒计时后缀：
// 超过 1 小时显示「·1h20m」，否则显示「·120s」；已过期或没有到期时间时返回空串。
function formatCooldownRemaining(cooldownUntil: number | null | undefined, nowSeconds = Math.floor(Date.now() / 1000)): string {
  const remaining = (cooldownUntil ?? 0) - nowSeconds;
  if (remaining <= 0) return "";
  if (remaining > 3600) {
    const h = Math.floor(remaining / 3600);
    const m = Math.floor((remaining % 3600) / 60);
    return `·${h}h${m}m`;
  }
  return `·${Math.max(1, remaining)}s`;
}

type AccountHealth = {
  key: string;
  label: string;
  detail: string;
  tone: StatusTone;
  /** 可选图标（如冷却用雪花图标代替文字） */
  icon?: ComponentType<{ className?: string }>;
  /** 冷却到期时间（unix 秒），用于实时倒计时 */
  cooldownUntil?: number | null;
  /** 上游错误码，换行显示在状态下方（如「冷却中」下一行 4011） */
  code?: string;
};

function accountHealth(account: Account): AccountHealth {
  if (account.status === "disabled" || account.status === "cooldown") {
    // 额度用尽按停用保存并带冷却到期时间：这类账号仍会正常签到（只是不接模型请求），
    // 标签固定写「用尽·仅签到」，剩余停用时间放到右侧红色感叹号的悬浮提示里。
    if (isQuotaExhaustedAccount(account)) {
      return {
        key: "disabled",
        label: "用尽·仅签到",
        detail: describeAccountReason(account.status_reason) || "积分/额度耗尽，仅签到",
        tone: "warning" as const,
      };
    }
  }
  if (account.status === "disabled") {
    const status = resolveStatus("disabled", "account");
    return {
      key: "disabled",
      label: status.label,
      code: extractErrorCode(account.status_reason) || undefined,
      detail: describeAccountReason(account.status_reason) || "已停用",
      // 停用与「用尽·仅签到」同色（warning 橙黄），两者都是不参与模型请求的停用态。
      tone: "warning" as const,
    };
  }
  if (account.status === "cooldown") {
    // 雪花图标 + 倒计时，错误码换行显示在状态下方；悬浮提示显示原文。
    const reason = account.status_reason || "";
    const status = resolveStatus("cooldown", "account");
    return {
      key: "abnormal",
      label: formatCooldownRemaining(account.cooldown_until),
      icon: Snowflake,
      cooldownUntil: account.cooldown_until,
      code: extractErrorCode(reason) || undefined,
      detail: describeAccountReason(reason) || "风控/配额冷却",
      tone: status.tone,
    };
  }
  if (account.status === "risk_blocked") {
    return {
      key: "invalid",
      label: "风控",
      code: extractErrorCode(account.status_reason) || undefined,
      detail: describeAccountReason(account.status_reason) || "被上游风控限制，重新登录无效",
      tone: "danger" as const,
    };
  }
  if (account.status === "relogin_required" || account.status === "invalid") {
    const status = resolveStatus("relogin_required", "account");
    return {
      key: "invalid",
      label: status.label,
      code: extractErrorCode(account.status_reason) || undefined,
      detail: describeAccountReason(account.status_reason) || "需要重新登录",
      tone: status.tone,
    };
  }
  // 请求 / 上游 / 模型输出类失败不改账号状态：last_error 只作详情，
  // 不把健康账号表面成「异常」。
  return {
    key: "normal",
    label: "正常",
    detail: describeAccountReason(account.last_error) || account.last_error || "可用",
    tone: "success" as const,
  };
}

/** 冷却倒计时：每秒刷新剩余时间，不用等 30 秒账号轮询才跳动。 */
const CooldownRemaining = memo(function CooldownRemaining({
  until,
}: {
  until: number;
}) {
  const [text, setText] = useState(() => formatCooldownRemaining(until));
  useEffect(() => {
    setText(formatCooldownRemaining(until));
    const timer = window.setInterval(
      () => setText(formatCooldownRemaining(until)),
      1000,
    );
    return () => window.clearInterval(timer);
  }, [until]);
  return <>{text}</>;
});

const AccountValidity = memo(function AccountValidity({
  account,
}: {
  account: Account;
}) {
  const days = daysUntil(account.token_expires_at);
  if (days === null) {
    return <span className="text-muted">—</span>;
  }
  const expired = days <= 0;
  const warning = !expired && days <= 7;
  const remaining = formatRemaining(account.token_expires_at);
  return (
    <div className="mx-auto w-28 whitespace-nowrap text-center">
      <p className={cn("text-xs", expired ? "text-danger" : warning ? "text-warning" : "text-ink")}>
        {expired ? "已过期" : remaining}
      </p>
      <Progress
        value={Math.min(100, Math.max(0, (days / 14) * 100))}
        className="mt-1"
        indicatorClassName={expired ? "bg-danger" : warning ? "bg-warning" : "bg-success"}
      />
    </div>
  );
});

/** 距到期多久：1 天内按小时，更久按天，不带空格。 */
function describeExpiry(expireAt: number): string {
  const seconds = expireAt - Date.now() / 1000;
  if (seconds <= 0) return "已过期";
  const hours = Math.floor(seconds / 3600);
  if (hours < 1) return "不到1小时";
  if (hours < 24) return `${hours}小时`;
  return `${Math.floor(hours / 24)}天`;
}

export function AccountsPage() {
  return <TraeAccountsPage />;
}

function TraeAccountsPage() {
  const queryClient = useQueryClient();
  const { provider } = useProviderFilter();
  const [search, setSearch] = useState("");
  const [statusFilter, setStatusFilter] = useState("all");
  const [loginMethodFilter, setLoginMethodFilter] = useState("all");
  const [poolFilter, setPoolFilter] = useState(POOL_ALL);
  const [newPoolOpen, setNewPoolOpen] = useState(false);
  const [poolDataOpen, setPoolDataOpen] = useState(false);
  const [deviceOpen, setDeviceOpen] = useState(false);
  const [moving, setMoving] = useState<Account | null>(null);
  const [addOpen, setAddOpen] = useState(false);
  const [detail, setDetail] = useState<Account | null>(null);
  const [editing, setEditing] = useState<Account | null>(null);
  const [deleting, setDeleting] = useState<Account | null>(null);
  const [powerFor, setPowerFor] = useState<Account | null>(null);
  const [modelOnly, setModelOnly] = useState(true);
  const [checkinOpen, setCheckinOpen] = useState(false);
  const [checkinRunning, setCheckinRunning] = useState(false);
  const [logsFor, setLogsFor] = useState<Account | null>(null);
  const [dragView, setDragView] = useState<AccountDragView | null>(null);
  const rowRefs = useRef(new Map<string, HTMLTableRowElement>());
  // 长按计时与 window 监听器的清理入口，组件卸载时兜底
  const pressCleanup = useRef<(() => void) | null>(null);
  const newPoolTimer = useRef<number | null>(null);
  const sortFrame = useRef<number | null>(null);
  const sortCleanupTimer = useRef<number | null>(null);

  useEffect(
    () => () => {
      pressCleanup.current?.();
      if (newPoolTimer.current) window.clearTimeout(newPoolTimer.current);
      if (sortCleanupTimer.current) window.clearTimeout(sortCleanupTimer.current);
      if (sortFrame.current) window.cancelAnimationFrame(sortFrame.current);
    },
    [],
  );

  const accountsQuery = useQuery({
    queryKey: ["admin", "accounts", provider, loginMethodFilter],
    queryFn: () => {
      const path =
        provider === "xhx" && loginMethodFilter !== "all"
          ? `/accounts${queryString({ login_method: loginMethodFilter })}`
          : "/accounts";
      return apiGet<AccountListResponse>(path);
    },
    refetchInterval: 30_000,
  });
  const creditsQuery = useQuery({
    queryKey: ["admin", "credits", provider],
    queryFn: () => apiGet<CreditSummary>("/credits"),
    // 后台刷新进行中时加快轮询，结果出来得更快；空闲时保持 60 秒
    refetchInterval: (query) =>
      query.state.data?.refreshing ? 2_000 : 60_000,
  });
  const poolsQuery = useQuery({
    queryKey: ["admin", "pools"],
    queryFn: () => apiGet<PoolListResponse>("/pools"),
    refetchInterval: 60_000,
  });
  // 设备注册状态：只给 trae 账号页用，有未注册/未确认设备时在「设备注册」按钮上提醒
  const deviceStatusQuery = useQuery({
    queryKey: ["admin", "device-status"],
    queryFn: () => apiGet<DeviceStatusResponse>("/accounts/device-status"),
    enabled: provider === "trae",
    refetchInterval: 30_000,
  });
  const unregisteredDevices =
    (deviceStatusQuery.data?.summary.unregistered ?? 0) +
    (deviceStatusQuery.data?.summary.unknown ?? 0);
  const detailQuery = useQuery({
    queryKey: ["admin", "account-detail", detail?.id],
    queryFn: () =>
      apiGet<{
        ok: boolean;
        account: Account;
        device: Record<string, unknown> | null;
      }>(`/accounts/${detail?.id}`),
    enabled: Boolean(detail?.id),
    staleTime: 10_000,
  });

  const accounts = accountsQuery.data?.accounts ?? [];
  const pools = poolsQuery.data?.pools ?? [];
  const poolNames = useMemo(
    () => new Map(pools.map((pool) => [pool.id, pool.name])),
    [pools],
  );
  const disabledPoolModes = useMemo(() => {
    const modes = new Map<string, PoolDisableMode>();
    for (const pool of pools) {
      if (!pool.disabled) continue;
      modes.set(pool.id, pool.disable_mode === "full" ? "full" : "checkin_only");
    }
    return modes;
  }, [pools]);
  // 选了具体的池：列表只看这个池，新添加的账号也进这个池
  const selectedPoolId =
    poolFilter === POOL_ALL || poolFilter === POOL_NONE ? "" : poolFilter;
  const credits = useMemo(
    () =>
      new Map(
        (creditsQuery.data?.accounts ?? []).map((item) => [item.account_id, item.balance]),
      ),
    [creditsQuery.data?.accounts],
  );
  // 后端标记为「正在刷新」的账号，只有这些账号的余额列显示转圈
  const refreshingCredits = useMemo(
    () =>
      new Set(
        (creditsQuery.data?.accounts ?? [])
          .filter((item) => item.refreshing)
          .map((item) => item.account_id),
      ),
    [creditsQuery.data?.accounts],
  );
  const creditPlans = useMemo(
    () =>
      new Map(
        (creditsQuery.data?.accounts ?? [])
          .filter((item) => item.plan)
          .map((item) => [item.account_id, item.plan as string]),
      ),
    [creditsQuery.data?.accounts],
  );
  // 账号页感叹号只提醒 7 天内到期的临期积分
  const expiringCredits = useMemo(() => {
    const now = Date.now() / 1000;
    const deadline = now + 7 * 86400;
    const map = new Map<
      string,
      { name: string; remaining: number; expire_at: number }[]
    >();
    for (const item of creditsQuery.data?.accounts ?? []) {
      const packs = (item.expiring ?? []).filter(
        (pack) => pack.expire_at > now && pack.expire_at <= deadline,
      );
      if (packs.length) map.set(item.account_id, packs);
    }
    return map;
  }, [creditsQuery.data?.accounts]);
  const powerDisabled = Boolean(
    powerFor &&
      (powerFor.status === "disabled" ||
        accountHealth(powerFor).key === "disabled" ||
        powerFor.model_requests_enabled === false ||
        poolDisableModeOf(powerFor, disabledPoolModes) !== null),
  );
  const detailInfo = detail ? (detailQuery.data?.account ?? detail) : null;
  const deviceInfo = (detailQuery.data?.device ?? {}) as Record<string, unknown>;
  const memoryMb = Math.round(Number(deviceInfo.memory || 0) / 1024 / 1024);
  const cpuText =
    [deviceInfo.cpu_brand, deviceInfo.cpu_model].filter(Boolean).join(" ") ||
    String(deviceInfo.cpu || "—");

  const filtered = useMemo(() => {
    const term = search.trim().toLowerCase();
    const list = accounts.filter((account) => {
      if (!matchesProvider(account.provider, provider)) return false;
      if (
        provider === "xhx" &&
        loginMethodFilter !== "all" &&
        account.login_method !== loginMethodFilter
      ) {
        return false;
      }
      if (term) {
        const haystack = [
          account.label,
          account.username,
          account.user_id,
          account.id,
        ]
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(term)) return false;
      }
      const poolMode = poolDisableModeOf(account, disabledPoolModes);
      const effectiveHealth = effectiveAccountHealth(account, poolMode);
      if (statusFilter === "checkin_only") {
        if (
          effectiveHealth.key !== "normal" ||
          (account.model_requests_enabled !== false && poolMode !== "checkin_only")
        ) {
          return false;
        }
      } else if (statusFilter !== "all" && effectiveHealth.key !== statusFilter) {
        return false;
      }
      if (poolFilter === POOL_NONE) {
        if (account.pool_id) return false;
      } else if (selectedPoolId && account.pool_id !== selectedPoolId) {
        return false;
      }
      return true;
    });
    if (poolFilter === POOL_ALL) return list;
    // 池视图按池内顺序展示，与「全部账号」的全局顺序互相独立
    return list
      .map((account, index) => ({ account, index }))
      .sort((x, y) => {
        const orderX = x.account.pool_sort_order ?? 0;
        const orderY = y.account.pool_sort_order ?? 0;
        return orderX !== orderY ? orderX - orderY : x.index - y.index;
      })
      .map((item) => item.account);
  }, [accounts, search, statusFilter, loginMethodFilter, poolFilter, selectedPoolId, provider, disabledPoolModes]);

  // 搜索或状态筛选生效时列表不是完整顺序，不开放拖动；池内与全部各有独立顺序
  const sortable = !search.trim() && statusFilter === "all";

  const reorderAccounts = useMutation({
    mutationFn: ({ ids, poolId }: { ids: string[]; poolId?: string }) =>
      apiPost("/accounts/order", poolId === undefined ? { ids } : { ids, pool_id: poolId }),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => {
      toast.error(errorMessage(error));
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
  });

  // 长按 260ms 激活拖动；激活前位移超过 8px 视为滚动，取消长按
  function beginSort(event: React.PointerEvent<HTMLButtonElement>, accountId: string) {
    if (!sortable || filtered.length < 2) return;
    if (event.pointerType === "mouse" && event.button !== 0) return;
    event.preventDefault();
    pressCleanup.current?.();
    // 多指同时按到两行时，丢弃上一段拖拽的视觉状态
    setDragView(null);

    const from = filtered.findIndex((item) => item.id === accountId);
    if (from < 0) return;
    const pointerId = event.pointerId;
    const handle = event.currentTarget;
    const startX = event.clientX;
    const startY = event.clientY;
    let timer = 0;
    let active = false;
    let dy = 0;
    let to = from;
    let metrics: { tops: number[]; heights: number[] } | null = null;

    function cleanup() {
      window.clearTimeout(timer);
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onCancel);
      document.body.classList.remove("account-sorting");
      // 指针移出窗口再松手也能收到 pointerup
      if (handle.hasPointerCapture(pointerId)) {
        handle.releasePointerCapture(pointerId);
      }
      if (pressCleanup.current === cleanup) pressCleanup.current = null;
    }

    function activate() {
      const rows = filtered.map((item) => rowRefs.current.get(item.id));
      if (rows.some((row) => !row)) return;
      const rects = (rows as HTMLTableRowElement[]).map((row) =>
        row.getBoundingClientRect(),
      );
      metrics = {
        tops: rects.map((rect) => rect.top),
        heights: rects.map((rect) => rect.height),
      };
      active = true;
      document.body.classList.add("account-sorting");
      setDragView({
        id: accountId,
        from,
        to: from,
        dy: 0,
        height: rects[from].height,
      });
    }

    function onMove(moveEvent: PointerEvent) {
      if (moveEvent.pointerId !== pointerId) return;
      if (!active) {
        if (
          Math.abs(moveEvent.clientY - startY) > 8 ||
          Math.abs(moveEvent.clientX - startX) > 8
        ) {
          cleanup();
        }
        return;
      }
      if (!metrics) return;
      moveEvent.preventDefault();
      dy = moveEvent.clientY - startY;
      const center = metrics.tops[from] + metrics.heights[from] / 2 + dy;
      to = from;
      while (
        to < metrics.tops.length - 1 &&
        center > metrics.tops[to + 1] + metrics.heights[to + 1] / 2
      ) {
        to += 1;
      }
      while (to > 0 && center < metrics.tops[to - 1] + metrics.heights[to - 1] / 2) {
        to -= 1;
      }
      setDragView({ id: accountId, from, to, dy, height: metrics.heights[from] });
    }

    function onUp(upEvent: PointerEvent) {
      if (upEvent.pointerId !== pointerId) return;
      const target = to;
      const commit = active && to !== from;
      cleanup();
      if (!commit) {
        setDragView(null);
        return;
      }
      finishSort(accountId, from, target);
    }

    function onCancel(cancelEvent: PointerEvent) {
      if (cancelEvent.pointerId !== pointerId) return;
      cleanup();
      setDragView(null);
    }

    pressCleanup.current = cleanup;
    try {
      handle.setPointerCapture(pointerId);
    } catch {
      // 指针已失效时忽略，仍然靠 window 监听兜底
    }
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onCancel);
    timer = window.setTimeout(activate, 260);
  }

  // 落位：先按新顺序改本地缓存，再补一段反位移动画，最后写回后端
  function finishSort(accountId: string, from: number, to: number) {
    const ids = filtered.map((item) => item.id);
    if (from < 0 || from >= ids.length) {
      setDragView(null);
      return;
    }
    const next = [...ids];
    const [moved] = next.splice(from, 1);
    next.splice(to, 0, moved);

    // 选着池子时只写该池的池内顺序；「全部账号」不传 pool_id，写全局顺序
    const poolId =
      poolFilter === POOL_ALL ? undefined : poolFilter === POOL_NONE ? "" : poolFilter;
    const row = rowRefs.current.get(accountId);
    const first = row?.getBoundingClientRect();
    flushSync(() => {
      setDragView(null);
      queryClient.setQueryData<AccountListResponse>(
        ["admin", "accounts", provider, loginMethodFilter],
        (current) => {
          if (!current) return current;
          if (poolId !== undefined) {
            // 池内排序只改各账号的池内排序位，不碰全部账号的展示顺序
            const order = new Map(next.map((id, index) => [id, index]));
            return {
              ...current,
              accounts: current.accounts.map((item) => {
                const index = order.get(item.id);
                return index === undefined ? item : { ...item, pool_sort_order: index };
              }),
            };
          }
          const byId = new Map(current.accounts.map((item) => [item.id, item]));
          const ordered = next
            .map((id) => byId.get(id))
            .filter((item): item is Account => Boolean(item));
          // 旧快照里没参与排序的账号（比如刚被导入）保持原顺序接在后面
          const untouched = current.accounts.filter((item) => !next.includes(item.id));
          return { ...current, accounts: [...ordered, ...untouched] };
        },
      );
    });
    if (row && first) {
      const delta = first.top - row.getBoundingClientRect().top;
      if (delta) {
        row.style.transition = "none";
        row.style.transform = `translateY(${delta}px)`;
        row.style.position = "relative";
        row.style.zIndex = "20";
        sortFrame.current = window.requestAnimationFrame(() => {
          sortFrame.current = null;
          row.style.transition = "transform 200ms cubic-bezier(0.22, 1, 0.36, 1)";
          row.style.transform = "";
          if (sortCleanupTimer.current) window.clearTimeout(sortCleanupTimer.current);
          sortCleanupTimer.current = window.setTimeout(() => {
            sortCleanupTimer.current = null;
            row.style.transition = "";
            row.style.position = "";
            row.style.zIndex = "";
          }, 220);
        });
      }
    }
    reorderAccounts.mutate({ ids: next, poolId });
  }

  // 两个批量刷新都在后台按错峰间隔进行，这里只提示已开始，列表会定时自动刷新
  // 两个批量刷新跟随左上角选中的池：全部账号、未分组或某个池
  const refreshScope = poolFilter === POOL_NONE ? "none" : selectedPoolId;
  const refreshTarget =
    poolFilter === POOL_NONE
      ? "未分组账号"
      : poolNames.get(selectedPoolId)
        ? `「${poolNames.get(selectedPoolId)}」`
        : "";
  const refreshCredits = useMutation({
    mutationFn: () =>
      apiPost<RefreshPointsResult>(
        "/credits/refresh",
        refreshScope ? { pool_id: refreshScope } : {},
      ),
    onSuccess: (data) => {
      if (data?.started === false) {
        toast.info(data.message || "已有一轮积分刷新在进行，完成后自动更新");
      } else {
        toast.success(
          `已开始刷新${refreshTarget ? `${refreshTarget}的` : ""}积分，按错峰间隔后台进行，稍后自动更新`,
        );
      }
      queryClient.invalidateQueries({ queryKey: ["admin", "credits"] });
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const refreshAccountCredits = useMutation({
    mutationFn: (account: Account) =>
      apiPost<RefreshPointsResult>("/credits/refresh", { account_id: account.id }),
    onSuccess: (data, account) => {
      const name = accountDisplayName(account);
      const item = data?.refreshed?.[0];
      if (item) {
        if (!item.ok) {
          toast.error(`「${name}」积分刷新失败：${item.error || "未知错误"}`);
        } else {
          toast.success(`「${name}」积分已刷新`);
        }
      } else if (data?.started === false) {
        toast.info(data.message || "已有一轮积分刷新在进行，完成后自动更新");
      } else {
        toast.success(`已开始刷新「${name}」积分，按错峰间隔后台进行，稍后自动更新`);
      }
      queryClient.invalidateQueries({ queryKey: ["admin", "credits"] });
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const refreshAll = useMutation({
    mutationFn: () =>
      apiPost<RefreshPointsResult>(
        refreshScope
          ? `/accounts/refresh-all${queryString({ pool_id: refreshScope })}`
          : "/accounts/refresh-all",
      ),
    onSuccess: (data) => {
      // 三个后端的令牌按钮都是提前跑一遍自动到期刷新，只刷临期账号，错峰在后台执行
      if (data?.started === false) {
        toast.info(data.message || "没有需要续期的账号，或已有一轮令牌刷新在进行");
      } else {
        toast.success(
          `已开始刷新${refreshTarget ? `${refreshTarget}的` : ""}到期账号令牌，按错峰间隔后台进行`,
        );
      }
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  const toggleStatus = useMutation({
    mutationFn: ({
      account,
      disable,
      modelOnly,
    }: {
      account: Account;
      disable: boolean;
      modelOnly: boolean;
    }) =>
      apiPatch(
        `/accounts/${account.id}`,
        !disable
          ? { disabled: false, model_requests_enabled: true }
          : modelOnly
            // 只停模型请求：账号保持启用，签到、续期与积分照常
            ? { model_requests_enabled: false }
            : { disabled: true },
      ),
    onMutate: ({ disable }) => {
      if (!disable && provider === "buddy") {
        toast.info("正在校验登录态…");
      }
    },
    onSuccess: (_, { disable, modelOnly }) => {
      toast.success(
        !disable
          ? "账号已启用"
          : modelOnly
            ? "已停用模型请求，签到继续"
            : "账号已停用",
      );
      setPowerFor(null);
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const refreshToken = useMutation({
    mutationFn: (account: Account) =>
      apiPost<{ ok?: boolean; skipped?: boolean; message?: string }>(
        provider === "xhx"
          ? `/accounts/${encodeURIComponent(account.id)}/renew`
          : `/accounts/${account.id}/refresh`,
      ),
    onSuccess: (data) => {
      if (data?.ok === false) {
        toast.error(data.message || "刷新失败");
      } else if (data?.skipped) {
        toast.info(
          data.message === "token refresh disabled" || data.message === "disabled"
            ? "令牌续期已关闭，未刷新"
            : data.message || "已跳过刷新",
        );
      } else {
        toast.success("令牌已刷新");
      }
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });
  const deleteAccount = useMutation({
    mutationFn: (account: Account) => apiDelete(`/accounts/${account.id}`),
    onSuccess: () => {
      toast.success("账号已删除");
      setDeleting(null);
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    },
    onError: (error) => toast.error(errorMessage(error)),
  });

  return (
    <>
      <PageHeader
        title="账号"
        description={`管理 ${providerInfo(provider).label} 账号，状态每 30 秒刷新`}
        actions={
          <>
            <Button variant="outline" onClick={() => setPoolDataOpen(true)}>
              <Layers className="h-4 w-4" />
              号池管理
            </Button>
            <Hint label={refreshTarget ? `只刷新${refreshTarget}` : "刷新全部账号"}>
              <Button
                variant="outline"
                disabled={refreshCredits.isPending}
                onClick={() => refreshCredits.mutate()}
              >
                <RefreshCw className={cn("h-4 w-4", refreshCredits.isPending && "animate-spin")} />
                刷新积分
              </Button>
            </Hint>
            <Hint label={refreshTarget ? `只刷新${refreshTarget}` : "刷新全部账号"}>
              <Button
                variant="outline"
                disabled={refreshAll.isPending}
                onClick={() => refreshAll.mutate()}
              >
                <RefreshCw className={cn("h-4 w-4", refreshAll.isPending && "animate-spin")} />
                刷新令牌
              </Button>
            </Hint>
            <Button
              variant="outline"
              className={cn(checkinRunning && "checkin-breathe")}
              onClick={() => setCheckinOpen(true)}
            >
              {checkinRunning ? (
                <>
                  <LoaderCircle className="h-4 w-4 animate-spin" />
                  正在签到
                </>
              ) : (
                <>
                  <CheckCircle2 className="h-4 w-4" />
                  每日签到
                </>
              )}
            </Button>
            {/* WorkBuddy 没有账号与设备绑定的流程，buddy 不显示设备注册 */}
            {provider !== "buddy" ? (
              <span className="relative inline-flex">
                <Button variant="outline" onClick={() => setDeviceOpen(true)}>
                  <Fingerprint className="h-4 w-4" />
                  {provider === "xhx" ? "设备绑定" : "设备注册"}
                </Button>
                {provider === "trae" && unregisteredDevices > 0 ? (
                  <span
                    title={`${unregisteredDevices} 个账号设备未注册，可能触发上游 4011`}
                    aria-label={`${unregisteredDevices} 个账号设备未注册`}
                    className="pointer-events-none absolute -right-1.5 -top-1.5 inline-flex h-[18px] min-w-[18px] items-center justify-center rounded-full bg-danger px-1 text-[11px] font-semibold leading-none text-white"
                  >
                    {unregisteredDevices}
                  </span>
                ) : null}
              </span>
            ) : null}
            <Button onClick={() => setAddOpen(true)}>
              <ArrowLeftRight className="h-4 w-4" />
              账号出入
            </Button>
          </>
        }
      />

      <div className="mb-4 flex flex-wrap items-center gap-3">
        <Select
          value={poolFilter}
          onValueChange={(value) => {
            // 「新增号池」不是筛选项：选它只弹新建框，当前筛选不变。
            // 下拉带着 110ms 收起动画，等它收完、焦点回到触发器之后再弹窗，
            // 否则弹窗会把它当成「点到外面」而立刻关掉
            if (value === POOL_NEW) {
              if (newPoolTimer.current) window.clearTimeout(newPoolTimer.current);
              newPoolTimer.current = window.setTimeout(() => {
                newPoolTimer.current = null;
                setNewPoolOpen(true);
              }, 250);
              return;
            }
            setPoolFilter(value);
          }}
        >
          <SelectTrigger className="w-40" aria-label="号池">
            <SelectValue placeholder="号池" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={POOL_ALL}>全部账号</SelectItem>
            <SelectItem value={POOL_NONE}>未分组</SelectItem>
            {pools.map((pool) => (
              <SelectItem key={pool.id} value={pool.id}>
                {pool.name}
                {pool.disabled ? "（已停用）" : ""}
              </SelectItem>
            ))}
            {/* 加号放在左侧图标列，和选中项的对勾同一位置。这里的图标会被包进
                文字层，拿不到 flex 的自动居中，所以要显式居中 */}
            <SelectItem value={POOL_NEW} className="text-accent">
              <span className="absolute left-2 top-1/2 flex h-3.5 w-3.5 -translate-y-1/2 items-center justify-center">
                <Plus className="h-3.5 w-3.5" />
              </span>
              新增号池
            </SelectItem>
          </SelectContent>
        </Select>
        <div className="relative w-64">
          <Search className="absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted" />
          <Input
            value={search}
            onChange={(event) => setSearch(event.target.value)}
            placeholder="搜索名称 / 备注 / UID"
            aria-label="搜索账号"
            className="pl-9"
          />
        </div>
        <Select value={statusFilter} onValueChange={setStatusFilter}>
          <SelectTrigger className="w-36" aria-label="状态筛选">
            <SelectValue placeholder="状态" />
          </SelectTrigger>
          <SelectContent>
            {STATUS_OPTIONS.map((option) => (
              <SelectItem key={option.value} value={option.value}>
                {option.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        {provider === "xhx" ? (
          <Select value={loginMethodFilter} onValueChange={setLoginMethodFilter}>
            <SelectTrigger className="w-40" aria-label="登录方式筛选">
              <SelectValue placeholder="登录方式" />
            </SelectTrigger>
            <SelectContent>
              {LOGIN_METHOD_OPTIONS.map((option) => (
                <SelectItem key={option.value} value={option.value}>
                  {option.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        ) : null}
        <p className="ml-auto text-13 text-muted">共 {filtered.length} 个账号</p>
      </div>

      {accountsQuery.isLoading ? (
        <TableSkeleton columns={8} />
      ) : filtered.length === 0 ? (
        <EmptyState
          title={accounts.length ? "没有匹配的账号" : "暂无账号"}
          description={
            accounts.length
              ? "调整搜索词或筛选条件后重试。"
              : provider === "xhx"
                ? "通过「账号出入」用密码/短信/扫码登录或导入 JSON 添加账号。"
                : provider === "buddy"
                  ? "通过「账号出入」完成官方登录或导入 JSON 添加账号。"
                  : "通过「账号出入」用登录助手、本机导入或 JSON 导入添加账号。"
          }
          action={
            accounts.length ? undefined : (
              <Button onClick={() => setAddOpen(true)}>
                <ArrowLeftRight className="h-4 w-4" />
                账号出入
              </Button>
            )
          }
        />
      ) : (
        <div className="overflow-hidden rounded-card border border-border bg-card">
          <Table className="table-fixed">
            <TableHeader>
              <TableRow>
                {accountColumnsFor(provider).map((column) => (
                  <TableHead
                    key={column.label}
                    className="text-center"
                    style={column.width ? { width: column.width } : undefined}
                  >
                    {column.label}
                  </TableHead>
                ))}
              </TableRow>
            </TableHeader>
            <TableBody>
              {filtered.map((account, index) => {
                const poolMode = poolDisableModeOf(account, disabledPoolModes);
                const poolDisabled = poolMode !== null;
                const health = effectiveAccountHealth(account, poolMode);
                const exhaustedUntil = isQuotaExhaustedAccount(account)
                  ? account.cooldown_until || null
                  : null;
                const plan = account.plan || creditPlans.get(account.id) || "";
                const dragging = dragView?.id === account.id;
                const powerOff =
                  health.key === "disabled" ||
                  account.status === "disabled" ||
                  account.model_requests_enabled === false ||
                  poolDisabled;
                let shift = 0;
                if (dragView && !dragging) {
                  if (index > dragView.from && index <= dragView.to) {
                    shift = -dragView.height;
                  } else if (index < dragView.from && index >= dragView.to) {
                    shift = dragView.height;
                  }
                }
                return (
                  <TableRow
                    key={account.id}
                    ref={(node) => {
                      if (node) rowRefs.current.set(account.id, node);
                      else rowRefs.current.delete(account.id);
                    }}
                    className={cn(
                      dragging &&
                        "account-row-dragging relative z-20 shadow-lg",
                      dragView && !dragging && "transition-transform duration-150 ease-out",
                    )}
                    style={
                      dragging && dragView
                        ? { transform: `translateY(${dragView.dy}px)` }
                        : shift
                          ? { transform: `translateY(${shift}px)` }
                          : undefined
                    }
                  >
                    <TableCell className="text-center font-medium text-ink">
                      {accountDisplayName(account)}
                      {account.pool_id && poolFilter === POOL_ALL ? (
                        <span className="mt-0.5 block text-xs font-normal text-muted">
                          {poolNames.get(account.pool_id) ?? ""}
                        </span>
                      ) : null}
                    </TableCell>
                    <TableCell className="text-center">
                      {provider === "buddy" ? (
                        account.account_type ? (
                          <Badge variant="muted">{buddyAccountTypeLabel(account.account_type)}</Badge>
                        ) : (
                          "—"
                        )
                      ) : provider === "xhx" ? (
                        account.login_method ? (
                          <Badge variant="muted">
                            {loginMethodLabel(account.login_method)}
                          </Badge>
                        ) : (
                          "—"
                        )
                      ) : plan ? (
                        <Badge
                          variant={plan.toLowerCase() === "free" ? "muted" : "accent"}
                        >
                          {plan}
                        </Badge>
                      ) : (
                        "—"
                      )}
                    </TableCell>
                    <TableCell className="max-w-[120px] truncate text-center text-muted">
                      {account.note || "—"}
                    </TableCell>
                    <TableCell className="truncate text-center font-mono text-xs text-muted">
                      {account.user_id || account.id}
                    </TableCell>
                    <TableCell className="text-center">
                      <span className="inline-flex items-center justify-center gap-1.5">
                        <Hint label={health.detail}>
                          <span className="inline-flex flex-col items-center gap-0.5 whitespace-nowrap">
                            <span className="inline-flex items-center gap-1.5">
                              <span
                                className={cn(
                                  "h-1.5 w-1.5 shrink-0 rounded-full",
                                  health.tone === "success"
                                    ? "bg-success"
                                    : health.tone === "warning"
                                      ? "bg-warning"
                                      : health.tone === "danger"
                                        ? "bg-danger"
                                        : "bg-muted",
                                )}
                              />
                              {health.icon || health.cooldownUntil ? (
                                <span
                                  className={cn(
                                    "inline-flex items-center gap-1",
                                    health.tone === "warning"
                                      ? "text-warning"
                                      : undefined,
                                  )}
                                >
                                  {health.icon ? (
                                    <health.icon className="h-3.5 w-3.5 shrink-0" />
                                  ) : null}
                                  {health.cooldownUntil ? (
                                    <CooldownRemaining until={health.cooldownUntil} />
                                  ) : (
                                    health.label
                                  )}
                                </span>
                              ) : (
                                health.label
                              )}
                              {account.status !== "disabled" &&
                              (account.model_requests_enabled === false ||
                                poolMode === "checkin_only") ? (
                                <span className="text-muted">·仅签到</span>
                              ) : null}
                            </span>
                            {health.code ? (
                              <span className="text-[11px] leading-none text-muted">
                                {health.code}
                              </span>
                            ) : null}
                          </span>
                        </Hint>
                        {exhaustedUntil || account.detached_models?.length ? (
                          <TooltipProvider delayDuration={100}>
                            <Tooltip>
                              <TooltipTrigger asChild>
                                <button
                                  type="button"
                                  aria-label={exhaustedUntil ? "额度用尽详情" : "模型限流"}
                                  className="inline-flex shrink-0 items-center text-warning transition-colors hover:text-danger"
                                >
                                  <CircleAlert className="h-3.5 w-3.5" />
                                </button>
                              </TooltipTrigger>
                              <TooltipContent
                                side="left"
                                className="rounded-card px-3.5 py-3"
                              >
                                {exhaustedUntil ? (
                                  <>
                                    <p className="text-xs font-medium text-ink">
                                      积分/额度用尽
                                    </p>
                                    <div className="mt-1.5 flex flex-col gap-0.5 text-xs text-muted">
                                      <span>
                                        剩余停用：{formatRemaining(exhaustedUntil)}
                                      </span>
                                      <span>
                                        恢复时间：{formatTime(exhaustedUntil)}
                                      </span>
                                    </div>
                                  </>
                                ) : null}
                                {account.detached_models?.length ? (
                                  <div
                                    className={cn(
                                      exhaustedUntil &&
                                        "mt-3 border-t border-border/60 pt-3",
                                    )}
                                  >
                                    <p className="text-xs font-medium text-ink">
                                      模型限流
                                    </p>
                                    <ul className="mt-2 flex flex-col gap-1.5 text-xs text-muted">
                                      {(account.detached_models ?? []).map((model) => {
                                        const until = account.detached_until?.[model];
                                        return (
                                          <li key={model} className="flex flex-col gap-0.5">
                                            <span>{model}</span>
                                            {until ? (
                                              <span>
                                                恢复时间：{formatTime(until)}（剩余 {formatRemaining(until)}）
                                              </span>
                                            ) : null}
                                          </li>
                                        );
                                      })}
                                    </ul>
                                  </div>
                                ) : null}
                              </TooltipContent>
                            </Tooltip>
                          </TooltipProvider>
                        ) : null}
                      </span>
                    </TableCell>
                    <TableCell className="text-center tabular-nums">
                      {refreshingCredits.has(account.id) ||
                      (refreshAccountCredits.isPending &&
                        refreshAccountCredits.variables?.id === account.id) ? (
                        <span
                          className="flex items-center justify-center leading-none"
                          aria-label="积分刷新中"
                        >
                          <LoaderCircle className="h-4 w-4 animate-spin text-ink" />
                        </span>
                      ) : credits.has(account.id) ? (
                        <span className="inline-flex items-center justify-center gap-1">
                          {formatNumber(credits.get(account.id))}
                          {expiringCredits.get(account.id)?.length ? (
                            <TooltipProvider delayDuration={100}>
                              <Tooltip>
                                <TooltipTrigger asChild>
                                  <button
                                    type="button"
                                    aria-label="7 天内过期的积分"
                                    className="text-warning transition-colors hover:text-danger"
                                  >
                                    <CircleAlert className="h-3.5 w-3.5" />
                                  </button>
                                </TooltipTrigger>
                                <TooltipContent
                                  side="left"
                                  className="rounded-card px-3.5 py-3"
                                >
                                  <p className="text-xs font-medium text-ink">
                                    临期积分
                                  </p>
                                  <ul className="mt-2 flex flex-col gap-1.5 text-xs text-muted tabular-nums">
                                    {(expiringCredits.get(account.id) ?? []).map((item) => (
                                      <li key={`${item.name}-${item.expire_at}`}>
                                        {describeExpiry(item.expire_at)}·
                                        {formatNumber(item.remaining)}
                                      </li>
                                    ))}
                                  </ul>
                                </TooltipContent>
                              </Tooltip>
                            </TooltipProvider>
                          ) : null}
                        </span>
                      ) : (
                        "—"
                      )}
                    </TableCell>
                    <TableCell>
                      <AccountValidity account={account} />
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center justify-center gap-1">
                        <IconAction
                          label={
                            sortable
                              ? "长按拖动排序"
                              : "清除搜索与状态筛选后可拖动排序"
                          }
                          className={cn(
                            "touch-none select-none",
                            !sortable && "cursor-not-allowed opacity-40",
                            dragging && "text-accent",
                          )}
                          onPointerDown={(event) => beginSort(event, account.id)}
                        >
                          <GripVertical className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label="详情"
                          onClick={() => setDetail(account)}
                        >
                          <UserRound className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label="账号日志"
                          onClick={() => setLogsFor(account)}
                        >
                          <ScrollText className="h-4 w-4" />
                        </IconAction>
                        <IconAction label="编辑备注" onClick={() => setEditing(account)}>
                          <Pencil className="h-4 w-4" />
                        </IconAction>
                        <IconAction label="移动号池" onClick={() => setMoving(account)}>
                          <FolderOutput className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label={powerOff ? "启用账号" : "停用账号"}
                          className={cn(powerOff && "text-warning hover:text-warning")}
                          onClick={() => {
                            if (poolDisabled) {
                              toast.error("该账号停用由号池管理");
                              return;
                            }
                            setModelOnly(true);
                            setPowerFor(account);
                          }}
                        >
                          <Power className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label="刷新积分"
                          disabled={
                            refreshAccountCredits.isPending &&
                            refreshAccountCredits.variables?.id === account.id
                          }
                          onClick={() => refreshAccountCredits.mutate(account)}
                        >
                          <Coins className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label="刷新令牌"
                          disabled={
                            (provider === "xhx"
                              ? !account.has_refresh_token && !account.has_password
                              : !account.has_refresh_token) || refreshToken.isPending
                          }
                          onClick={() => refreshToken.mutate(account)}
                        >
                          <RefreshCw className="h-4 w-4" />
                        </IconAction>
                        <IconAction
                          label="删除账号"
                          className="text-danger hover:text-danger"
                          onClick={() => setDeleting(account)}
                        >
                          <Trash2 className="h-4 w-4" />
                        </IconAction>
                      </div>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </div>
      )}

      {provider === "xhx" ? (
        <XhxDeviceBindDialog open={deviceOpen} onOpenChange={setDeviceOpen} />
      ) : (
        <DeviceRegisterDialog open={deviceOpen} onOpenChange={setDeviceOpen} />
      )}

      <AddAccountDialog
        open={addOpen}
        onOpenChange={setAddOpen}
        accounts={accounts}
        pools={pools}
        poolId={selectedPoolId}
        onAdded={() => {
          queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
          queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
          queryClient.invalidateQueries({ queryKey: ["admin", "credits"] });
          setAddOpen(false);
        }}
        onExported={(result) => {
          queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
          queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
          if (result.disabled > 0) {
            queryClient.invalidateQueries({ queryKey: ["admin", "credits"] });
          }
        }}
      />

      <PoolManageDialog
        open={poolDataOpen}
        onOpenChange={setPoolDataOpen}
        accounts={accounts}
        pools={pools}
        credits={(creditsQuery.data?.accounts ?? []) as CreditRow[]}
      />

      <NewPoolDialog
        open={newPoolOpen}
        onOpenChange={setNewPoolOpen}
        onCreated={(poolId: string) => {
          setPoolFilter(poolId);
          queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
        }}
      />

      <MovePoolDialog
        account={moving}
        pools={pools}
        onClose={() => setMoving(null)}
        onSaved={() => {
          setMoving(null);
          queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
          queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
        }}
      />

      <Dialog open={Boolean(detail)} onOpenChange={(open) => !open && setDetail(null)}>
        <SheetContent>
          {detailInfo ? (
            <>
              <DialogHeader>
                <DialogTitle>{detailInfo.username || detailInfo.label || "账号详情"}</DialogTitle>
                <DialogDescription>
                  仅展示公开字段；token 与设备私钥不下发前端
                </DialogDescription>
              </DialogHeader>
              <dl className="mt-6 divide-y divide-border/70 text-13">
                {[
                  ["ID", detailInfo.id],
                  ["名称", detailInfo.username || "—"],
                  ["备注", detailInfo.note || "—"],
                  ["UID", detailInfo.user_id || "—"],
                  ["版本", detailInfo.edition || "—"],
                  ["Host", detailInfo.host || "—"],
                  ["Plan", detailInfo.plan || "—"],
                  [
                    "状态",
                    (() => {
                      const health = accountHealth(detailInfo);
                      if (!health.icon) return health.label;
                      const remaining = formatCooldownRemaining(
                        health.cooldownUntil,
                      );
                      return `冷却中${remaining}${health.code ? `（${health.code}）` : ""}`;
                    })(),
                  ],
                  ["状态原因", describeAccountReason(detailInfo.status_reason) || "—"],
                  ["冷却/停用到期", formatTime(detailInfo.cooldown_until)],
                  ["并发限制", String(detailInfo.concurrency_limit)],
                  ["token 有效期", formatTime(detailInfo.token_expires_at)],
                  ["refresh 有效期", formatTime(detailInfo.refresh_expires_at)],
                  ["最近使用", formatTime(detailInfo.last_used_at)],
                  ["最近刷新", formatTime(detailInfo.last_refreshed_at)],
                  ["refresh token", detailInfo.has_refresh_token ? "已保存" : "缺失"],
                  ["是否可续期", renewLabel(detailInfo)],
                  ["最近错误", describeAccountReason(detailInfo.last_error) || "—"],
                ].map(([label, value]) => (
                  <div key={String(label)} className="flex items-start justify-between gap-4 py-2.5">
                    <dt className="shrink-0 text-muted">{label}</dt>
                    <dd className="break-all text-right text-ink">{value}</dd>
                  </div>
                ))}
              </dl>
              <div className="mt-6 border-t border-border pt-4">
                <h3 className="text-13 font-medium text-ink">模拟设备信息</h3>
                <dl className="mt-2 divide-y divide-border/70 text-13">
                  {[
                    ["设备名称", deviceInfo.device_name || "—"],
                    ["设备型号", deviceInfo.device_model || "—"],
                    ["设备厂商", deviceInfo.device_manufacturer || "—"],
                    ["设备 ID", deviceInfo.device_id || "—"],
                    ["Machine ID", deviceInfo.machine_id || "—"],
                    ["设备类型", deviceInfo.device_type || "—"],
                    ["平台", deviceInfo.platform || "—"],
                    ["平台码", deviceInfo.platform_code || "—"],
                    ["操作系统", deviceInfo.os_name || "—"],
                    ["OS 版本", deviceInfo.os_version || "—"],
                    ["内核", deviceInfo.os_kernel || "—"],
                    ["CPU", cpuText],
                    ["CPU 核心", String(deviceInfo.cpu_count || "—")],
                    [
                      "内存",
                      memoryMb ? `${(memoryMb / 1024).toFixed(0)} GB` : "—",
                    ],
                    [
                      "屏幕",
                      deviceInfo.screen_width && deviceInfo.screen_height
                        ? `${deviceInfo.screen_width} x ${deviceInfo.screen_height}`
                        : "—",
                    ],
                    ["语言", deviceInfo.language || "—"],
                    ["应用版本", deviceInfo.app_version || "—"],
                    ["设备公钥", deviceInfo.public_key ? "已生成" : "缺失"],
                  ].map(([label, value]) => (
                    <div
                      key={String(label)}
                      className="flex items-start justify-between gap-4 py-2.5"
                    >
                      <dt className="shrink-0 text-muted">{String(label)}</dt>
                      <dd className="break-all text-right text-ink">{String(value)}</dd>
                    </div>
                  ))}
                </dl>
              </div>
            </>
          ) : null}
        </SheetContent>
      </Dialog>

      <EditAccountDialog
        account={editing}
        onClose={() => setEditing(null)}
        onSaved={() => {
          setEditing(null);
          queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
        }}
      />

      <Dialog open={Boolean(deleting)} onOpenChange={(open) => !open && setDeleting(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>删除账号</DialogTitle>
            <DialogDescription>
              删除「{deleting ? accountDisplayName(deleting) : ""}」？
              该操作不可撤销，账号 token 与设备信息一并移除。
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button variant="outline" onClick={() => setDeleting(null)}>
              取消
            </Button>
            <Button
              variant="danger"
              disabled={deleteAccount.isPending}
              onClick={() => deleting && deleteAccount.mutate(deleting)}
            >
              确认删除
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={Boolean(powerFor)} onOpenChange={(open) => !open && setPowerFor(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{powerDisabled ? "启用账号" : "停用账号"}</DialogTitle>
            <DialogDescription>
              {powerDisabled
                ? `启用「${powerFor ? accountDisplayName(powerFor) : ""}」后恢复参与模型请求，签到与令牌刷新照常。`
                : `停用「${powerFor ? accountDisplayName(powerFor) : ""}」后不再参与模型请求。`}
            </DialogDescription>
          </DialogHeader>
          {powerDisabled ? null : (
            <div className="flex items-start justify-between gap-4 rounded-tile border border-border bg-canvas px-3 py-2.5">
              <div className="min-w-0">
                <p className="text-13 text-ink">仅停用账号模型请求</p>
                <p className="mt-0.5 text-xs text-muted">
                  开启后仅停模型请求，签到、令牌刷新与积分照常；关闭则完全停用。
                </p>
              </div>
              <Switch
                checked={modelOnly}
                onCheckedChange={setModelOnly}
                aria-label="仅停用账号模型请求"
              />
            </div>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => setPowerFor(null)}>
              取消
            </Button>
            <Button
              variant={powerDisabled ? "default" : "danger"}
              disabled={toggleStatus.isPending}
              onClick={() =>
                powerFor &&
                toggleStatus.mutate({
                  account: powerFor,
                  disable: !powerDisabled,
                  modelOnly,
                })
              }
            >
              {powerDisabled ? "启用" : "停用"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <AccountLogsDialog account={logsFor} onClose={() => setLogsFor(null)} />

      {provider === "xhx" ? (
        <XhxCheckinDialog
          open={checkinOpen}
          onOpenChange={setCheckinOpen}
          accounts={accounts}
          pools={pools}
          onRunningChange={setCheckinRunning}
        />
      ) : (
        <CheckinDialog
          open={checkinOpen}
          onOpenChange={setCheckinOpen}
          accounts={accounts}
          pools={pools}
          onRunningChange={setCheckinRunning}
        />
      )}
    </>
  );
}

type AccountEvent = {
  id: number;
  event: string;
  detail: string;
  created_at: number;
};

type AccountEventPage = {
  ok: boolean;
  events: AccountEvent[];
  counts: Record<string, number>;
  has_more: boolean;
};

const LOG_PAGE_SIZE = 50;
const LOG_POLL_MS = 15_000;

const LOG_CATEGORIES = [
  { value: "", label: "全部", icon: List },
  { value: "checkin", label: "签到", icon: CalendarCheck },
  { value: "token", label: "续期", icon: RefreshCw },
  { value: "credit", label: "积分", icon: Coins },
  { value: "maintenance", label: "维护", icon: Wrench },
  { value: "status", label: "状态", icon: Activity },
  { value: "account", label: "账号", icon: UserRound },
  { value: "other", label: "其他", icon: CircleAlert },
];

// 事件名由后端按前缀写出，这里只负责展示文案与颜色
const LOG_EVENT_META: Record<string, { label: string; tone: StatusTone }> = {
  checkin_ok: { label: "签到成功", tone: "success" },
  checkin_already: { label: "今日已签", tone: "pending" },
  checkin_rate_limited: { label: "签到限流", tone: "warning" },
  checkin_failed: { label: "签到失败", tone: "danger" },
  reward_ok: { label: "领取奖励", tone: "success" },
  reward_failed: { label: "领取奖励失败", tone: "danger" },
  travel_departed: { label: "派出旅行", tone: "success" },
  travel_claimed: { label: "领取旅行奖励", tone: "success" },
  travel_failed: { label: "旅行失败", tone: "danger" },
  task_accepted: { label: "接受任务", tone: "muted" },
  task_claimed: { label: "领取任务奖励", tone: "success" },
  task_failed: { label: "任务失败", tone: "danger" },
  streak_redeemed: { label: "兑换连登奖励", tone: "success" },
  streak_failed: { label: "连登兑换失败", tone: "danger" },
  makeup_used: { label: "补登", tone: "success" },
  makeup_failed: { label: "补登失败", tone: "danger" },
  buddy_opened: { label: "开 Buddy 盲盒", tone: "success" },
  buddy_open_failed: { label: "开 Buddy 盲盒失败", tone: "danger" },
		gift_claimed: { label: "领取新人礼包", tone: "success" },
		gift_failed: { label: "礼包领取失败", tone: "danger" },
		activity_report_ok: { label: "活跃上报", tone: "success" },
		activity_report_failed: { label: "活跃上报失败", tone: "danger" },
  compensation_claimed: { label: "领取补偿", tone: "success" },
  lottery_drawn: { label: "抽奖", tone: "success" },
  lottery_failed: { label: "抽奖失败", tone: "danger" },
  redeem_ok: { label: "兑换码兑换成功", tone: "success" },
  redeem_failed: { label: "兑换码兑换失败", tone: "danger" },
  token_refresh_ok: { label: "续期成功", tone: "success" },
  token_refreshed: { label: "令牌更新", tone: "success" },
  token_refresh_failed: { label: "续期失败", tone: "danger" },
  token_refresh_skipped: { label: "续期延后", tone: "warning" },
  credit_refresh_ok: { label: "积分刷新成功", tone: "success" },
  credit_refresh_failed: { label: "积分刷新失败", tone: "danger" },
  credit_packages_failed: { label: "临期积分查询失败", tone: "warning" },
  credit_exhausted: { label: "积分耗尽", tone: "danger" },
  keepalive_ok: { label: "保活成功", tone: "success" },
  keepalive_failed: { label: "保活失败", tone: "danger" },
  login_check_ok: { label: "登录态有效", tone: "success" },
  login_check_failed: { label: "登录态失效", tone: "danger" },
  catalog_refresh_ok: { label: "目录刷新成功", tone: "success" },
  catalog_refresh_failed: { label: "目录刷新失败", tone: "danger" },
  account_imported: { label: "导入账号", tone: "accent" },
  account_reimported: { label: "重新导入", tone: "accent" },
  account_deleted: { label: "删除账号", tone: "muted" },
  device_bind_ok: { label: "绑定设备", tone: "success" },
  device_bind_failed: { label: "绑定失败", tone: "danger" },
  status_active: { label: "恢复正常", tone: "success" },
  status_cooldown: { label: "冷却中", tone: "warning" },
  status_relogin_required: { label: "失效", tone: "danger" },
  status_disabled: { label: "停用", tone: "warning" },
  status_invalid: { label: "失效", tone: "danger" },
  status_risk_blocked: { label: "风控", tone: "danger" },
  login_ok: { label: "登录成功", tone: "success" },
  logout_ok: { label: "登出成功", tone: "muted" },
  import_pending: { label: "待确认账号", tone: "warning" },
  credential_export: { label: "导出凭据", tone: "muted" },
  note_updated: { label: "更新备注", tone: "muted" },
  model_rate_limited: { label: "模型限流", tone: "warning" },
  };

function logEventMeta(event: string): { label: string; tone: StatusTone } {
  const meta = LOG_EVENT_META[event];
  if (meta) return meta;
  if (event.endsWith("_failed")) return { label: event, tone: "danger" };
  if (event.endsWith("_ok") || event.endsWith("_refreshed")) {
    return { label: event, tone: "success" };
  }
  return { label: event, tone: "muted" };
}

function logEventIcon(event: string) {
  if (event.startsWith("checkin_")) return CalendarCheck;
  if (event.startsWith("reward_")) return Gift;
  if (event.startsWith("token_")) return RefreshCw;
  if (event.startsWith("credit_")) return Coins;
  if (event.startsWith("device_")) return Fingerprint;
  if (event.startsWith("keepalive_") || event.startsWith("catalog_")) return Wrench;
  if (event.startsWith("login_")) return ShieldCheck;
  if (event === "account_deleted") return Trash2;
  if (event.startsWith("account_")) return UserRound;
  if (event.startsWith("status_")) return Activity;
  // buddy 定时活动的事件
  if (event.startsWith("travel_")) return Plane;
  if (event.startsWith("task_")) return ListChecks;
  if (event.startsWith("streak_")) return Flame;
  if (event.startsWith("gift_") || event.startsWith("compensation_")) return Gift;
  if (event.startsWith("lottery_")) return Dices;
  if (event.startsWith("redeem_")) return TicketCheck;
  if (event.startsWith("makeup_")) return CalendarCheck;
  if (event.startsWith("buddy_")) return Gift;
  return CircleAlert;
}

function AccountLogsDialog({
  account,
  onClose,
}: {
  account: Account | null;
  onClose: () => void;
}) {
  const { provider } = useProviderFilter();
  const accountId = account?.id ?? "";
  const [category, setCategory] = useState("all");
  const [events, setEvents] = useState<AccountEvent[]>([]);
  const [counts, setCounts] = useState<Record<string, number>>({});
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState("");
  const [tick, setTick] = useState(0);
  // 轮询时按已加载的条数取回，避免把翻过的历史顶掉；上限交给后端截断
  const loadedRef = useRef(LOG_PAGE_SIZE);
  const hasLoadedRef = useRef(false);

  const categoryParam = category === "all" ? "" : category;

  useEffect(() => {
    setCategory("all");
    setEvents([]);
    setCounts({});
    setHasMore(false);
    setError("");
  }, [accountId]);

  useEffect(() => {
    loadedRef.current = LOG_PAGE_SIZE;
    hasLoadedRef.current = false;
  }, [accountId, category]);

  useEffect(() => {
    if (!accountId) return;
    let cancelled = false;
    setLoading(!hasLoadedRef.current);
    apiGet<AccountEventPage>(
      `/accounts/${accountId}/events${queryString({
        category: categoryParam,
        limit: loadedRef.current,
      })}`,
    )
      .then((data) => {
        if (cancelled) return;
        const rows = data.events ?? [];
        setEvents(rows);
        setCounts(data.counts ?? {});
        setHasMore(Boolean(data.has_more));
        setError("");
        loadedRef.current = Math.max(LOG_PAGE_SIZE, rows.length);
        hasLoadedRef.current = true;
      })
      .catch((err) => {
        if (!cancelled) {
          setError(errorMessage(err, "日志读取失败"));
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [accountId, categoryParam, tick]);

  // 弹窗开着时定时刷新，方便盯着签到与续期的结果
  useEffect(() => {
    if (!accountId) return;
    const timer = window.setInterval(() => setTick((value) => value + 1), LOG_POLL_MS);
    return () => window.clearInterval(timer);
  }, [accountId]);

  async function loadMore() {
    if (!accountId || !events.length || loadingMore) return;
    setLoadingMore(true);
    try {
      const data = await apiGet<AccountEventPage>(
        `/accounts/${accountId}/events${queryString({
          category: categoryParam,
          limit: LOG_PAGE_SIZE,
          before: events[events.length - 1].id,
        })}`,
      );
      setEvents((current) => {
        const seen = new Set(current.map((item) => item.id));
        const merged = [
          ...current,
          ...(data.events ?? []).filter((item) => !seen.has(item.id)),
        ];
        loadedRef.current = merged.length;
        return merged;
      });
      setCounts(data.counts ?? {});
      setHasMore(Boolean(data.has_more));
    } catch (err) {
      toast.error(errorMessage(err, "日志读取失败"));
    } finally {
      setLoadingMore(false);
    }
  }

  const total = Object.values(counts).reduce((sum, value) => sum + value, 0);

  return (
    <Dialog open={Boolean(account)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <DialogTitle>账号日志</DialogTitle>
          <DialogDescription>
            {account ? accountDisplayName(account) : ""} · 每个账号保留最近
            {provider === "buddy" ? 500 : 1000} 条记录，签到、续期、积分与状态结果均会记录
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-wrap gap-1.5">
          {LOG_CATEGORIES.filter(
            (item) => item.value !== "other" || (counts.other ?? 0) > 0,
          ).map((item) => {
            const count = item.value
              ? counts[item.value] ?? 0
              : total;
            const active = category === item.value;
            const Icon = item.icon;
            return (
              <button
                key={item.value}
                type="button"
                onClick={() => setCategory(item.value)}
                className={cn(
                  "inline-flex items-center gap-1.5 rounded-chip border px-2.5 py-1 text-xs transition-colors",
                  active
                    ? "border-accent/40 bg-accent/10 text-accent"
                    : "border-border bg-card text-muted hover:text-ink",
                )}
              >
                <Icon className="h-3.5 w-3.5 shrink-0" />
                {item.label}
                <span className="tabular-nums opacity-70">{count}</span>
              </button>
            );
          })}
        </div>
        <div className="max-h-[52vh] min-h-[220px] overflow-y-auto overscroll-contain rounded-tile border border-border bg-canvas/40">
          {loading ? (
            <p className="flex items-center justify-center gap-2 py-12 text-13 text-muted">
              <LoaderCircle className="h-4 w-4 animate-spin" />
              正在读取日志…
            </p>
          ) : error ? (
            <p className="py-12 text-center text-13 text-danger">{error}</p>
          ) : events.length === 0 ? (
            <p className="py-12 text-center text-13 text-muted">还没有日志</p>
          ) : (
            <div className="divide-y divide-border/70">
              {events.map((item) => {
                const meta = logEventMeta(item.event);
                const EventIcon = logEventIcon(item.event);
                return (
                  <div key={item.id} className="flex flex-col gap-1 px-3 py-2.5">
                    <div className="flex items-center gap-2">
                      <StatusBadge
                        tone={meta.tone}
                        label={
                          <span className="inline-flex items-center gap-1">
                            <EventIcon className="h-3 w-3 shrink-0" />
                            {meta.label}
                          </span>
                        }
                      />
                      <span className="tabular-nums text-xs text-muted">
                        {formatTime(item.created_at)}
                      </span>
                    </div>
                    {item.detail ? (
                      <p className="break-all text-13 text-ink">{item.detail}</p>
                    ) : null}
                  </div>
                );
              })}
            </div>
          )}
        </div>
        {hasMore ? (
          <Button
            variant="outline"
            disabled={loadingMore}
            onClick={() => void loadMore()}
          >
            {loadingMore ? "加载中…" : "加载更多"}
          </Button>
        ) : null}
        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}


function NewPoolDialog({
  open,
  onOpenChange,
  onCreated,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreated: (poolId: string) => void;
}) {
  const [name, setName] = useState("");
  const [pending, setPending] = useState(false);

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (!name.trim()) {
      toast.error("号池名称不能为空");
      return;
    }
    setPending(true);
    try {
      const data = await apiPost<{ ok: boolean; pool: AccountPool }>("/pools", {
        name: name.trim(),
      });
      toast.success(`已创建号池「${data.pool.name}」`);
      setName("");
      onOpenChange(false);
      onCreated(data.pool.id);
    } catch (error) {
      toast.error(errorMessage(error, "创建失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>新增号池</DialogTitle>
          <DialogDescription>
            号池是一组账号；密钥选定后仅使用该池账号，各池互不影响。
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={submit} className="flex flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="pool-name">名称</Label>
            <Input
              id="pool-name"
              maxLength={40}
              value={name}
              onChange={(event) => setName(event.target.value)}
              placeholder="如：主力池"
            />
          </div>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
              取消
            </Button>
            <Button type="submit" disabled={pending}>
              {pending ? "创建中…" : "创建"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

function MovePoolDialog({
  account,
  pools,
  onClose,
  onSaved,
}: {
  account: Account | null;
  pools: AccountPool[];
  onClose: () => void;
  onSaved: () => void;
}) {
  // 空字符串表示未分组
  const [target, setTarget] = useState("");
  const [pending, setPending] = useState(false);

  useEffect(() => {
    setTarget(account?.pool_id ?? "");
  }, [account]);

  async function save() {
    if (!account) return;
    setPending(true);
    try {
      await apiPatch(`/accounts/${account.id}`, { pool_id: target });
      toast.success(
        target
          ? `已移至「${pools.find((pool) => pool.id === target)?.name ?? ""}」`
          : "已移至未分组",
      );
      onSaved();
    } catch (error) {
      toast.error(errorMessage(error, "移动失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <Dialog open={Boolean(account)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>移动号池</DialogTitle>
          <DialogDescription>
            将「{account ? accountDisplayName(account) : ""}」移至其他号池；
            使用它的密钥会按新号池重新判断可用账号。
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="account-pool">号池</Label>
          <Select value={target || POOL_NONE} onValueChange={(value) => setTarget(value === POOL_NONE ? "" : value)}>
            <SelectTrigger id="account-pool" aria-label="号池">
              <SelectValue placeholder="选择号池" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={POOL_NONE}>未分组</SelectItem>
              {pools.map((pool) => (
                <SelectItem key={pool.id} value={pool.id}>
                  {pool.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={onClose}>
            取消
          </Button>
          <Button disabled={pending || target === (account?.pool_id ?? "")} onClick={save}>
            {pending ? "移动中…" : "移动"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function EditAccountDialog({
  account,
  onClose,
  onSaved,
}: {
  account: Account | null;
  onClose: () => void;
  onSaved: () => void;
}) {
  const [note, setNote] = useState("");
  const [pending, setPending] = useState(false);

  useEffect(() => {
    setNote(account?.note ?? "");
  }, [account]);

  async function save(event: React.FormEvent) {
    event.preventDefault();
    if (!account) return;
    setPending(true);
    try {
      await apiPatch(`/accounts/${account.id}`, {
        note: note.trim(),
      });
      toast.success("账号设置已保存");
      onSaved();
    } catch (error) {
      toast.error(errorMessage(error, "保存失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <Dialog open={Boolean(account)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>编辑备注</DialogTitle>
          <DialogDescription>
            给账号设置本地备注，方便区分和标记账号。
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={save} className="flex flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="account-note">备注</Label>
            <Input
              id="account-note"
              maxLength={80}
              value={note}
              onChange={(event) => setNote(event.target.value)}
              placeholder="仅本地保存"
            />
          </div>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={onClose}>
              取消
            </Button>
            <Button type="submit" disabled={pending}>
              {pending ? "保存中…" : "保存"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}

const ADD_ACCOUNT_DIALOG_META = {
  assistant: {
    title: "登录助手",
    description: "下载专属登录助手，双击运行后完成登录。",
  },
  manual: {
    title: "手动输入",
    description: "填写 UID 与 token 手动导入账号。",
  },
  local: {
    title: "本机导入",
    description: "读取本机 Trae CN 已登录账号的 storage.json。",
  },
  json: {
    title: "JSON 导入",
    description: "选择账号 JSON 文件，可一次导入多个。",
  },
  } as const;

function AddAccountDialog({
  open,
  onOpenChange,
  accounts,
  pools,
  poolId,
  onAdded,
  onExported,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  accounts: Account[];
  pools: AccountPool[];
  // 账号页当前选中的池：新账号默认进这个池；空表示未分组
  poolId: string;
  onAdded: () => void;
  onExported: (result: ExportAccountsResult) => void;
}) {
  const { provider } = useProviderFilter();
  const [mode, setMode] = useState<
    "assistant" | "manual" | "local" | "json" | null
  >(null);
  const [exportOpen, setExportOpen] = useState(false);
  // 弹窗底部号池选择器：默认跟随账号页选中的池，打开期间可改；新账号与登录出口都按它走
  const [targetPool, setTargetPool] = useState(poolId);
  const modeRef = useRef(mode);
  modeRef.current = mode;

  useEffect(() => {
    if (open) setTargetPool(poolId);
  }, [open, poolId]);

  // 弹窗关闭（包括外部把 open 置为 false）时，登录助手默认失效
  useEffect(() => {
    if (open) return;
    if (modeRef.current === "assistant") {
      void apiPost("/accounts/import/code/close", {}).catch(() => {});
    }
    setMode(null);
    setExportOpen(false);
  }, [open]);

  // 账号导出是「账号出入」弹窗内的二级弹窗，必须渲染在父 DialogContent 内，
  // 否则打开导出时父弹窗会把焦点移动当成点到外面而关闭。
  const exportDialog = (
    <ExportAccountsDialog
      open={exportOpen}
      onOpenChange={setExportOpen}
      accounts={accounts}
      pools={pools}
      onExported={onExported}
    />
  );

  if (provider === "xhx") {
    return (
      <XhxAddAccountDialog
        open={open}
        onOpenChange={onOpenChange}
        onAdded={onAdded}
        pools={pools}
        poolId={targetPool}
        onPoolChange={setTargetPool}
        onExport={() => setExportOpen(true)}
        exportOpen={exportOpen}
        exportDialog={exportDialog}
      />
    );
  }

  if (provider === "buddy") {
    return (
      <BuddyAddAccountDialog
        open={open}
        onOpenChange={onOpenChange}
        onAdded={onAdded}
        pools={pools}
        poolId={targetPool}
        onPoolChange={setTargetPool}
        onExport={() => setExportOpen(true)}
        exportOpen={exportOpen}
        exportDialog={exportDialog}
      />
    );
  }

  function revokeAssistant() {
    void apiPost("/accounts/import/code/close", {}).catch(() => {});
  }

  function closeMode() {
    if (modeRef.current === "assistant") revokeAssistant();
    setMode(null);
  }

  function finish() {
    if (modeRef.current === "assistant") revokeAssistant();
    setMode(null);
    onAdded();
    onOpenChange(false);
  }

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (!next) closeMode();
        onOpenChange(next);
      }}
    >
      <DialogContent
        className="max-h-[85vh] max-w-xl overflow-y-auto"
        onPointerDownOutside={(event) => {
          if (exportOpen) event.preventDefault();
        }}
        onEscapeKeyDown={(event) => {
          if (exportOpen) event.preventDefault();
        }}
      >
        <DialogHeader>
          <DialogTitle>账号出入</DialogTitle>
          <DialogDescription>
            支持登录助手、手动输入、本机导入、JSON 导入与账号导出。
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-nowrap gap-1.5 overflow-x-auto">
          <Button className="shrink-0 px-3" onClick={() => setMode("assistant")}>
            <Download className="h-4 w-4" />
            登录助手
          </Button>
          <Button className="shrink-0 px-3" variant="outline" onClick={() => setMode("manual")}>
            <Keyboard className="h-4 w-4" />
            手动输入
          </Button>
          <Button className="shrink-0 px-3" variant="outline" onClick={() => setMode("local")}>
            <FolderInput className="h-4 w-4" />
            本机导入
          </Button>
          <Button className="shrink-0 px-3" variant="outline" onClick={() => setMode("json")}>
            <FileJson className="h-4 w-4" />
            JSON 导入
          </Button>
          <Button className="shrink-0 px-3" variant="outline" onClick={() => setExportOpen(true)}>
            <FolderOutput className="h-4 w-4" />
            账号导出
          </Button>
        </div>
        <DialogFooter>
          <span className="mr-auto text-xs text-muted">新账号加入</span>
          <PoolPicker pools={pools} value={targetPool} onChange={setTargetPool} />
          <DialogClose asChild>
            <Button variant="outline">关闭</Button>
          </DialogClose>
        </DialogFooter>
        {/* 嵌套弹窗要渲染在父弹窗内容里面，否则父弹窗会把焦点移动当成点到外面而关闭 */}
        <Dialog
          open={mode !== null}
          onOpenChange={(next) => {
            if (!next) closeMode();
          }}
        >
          <DialogContent className="max-h-[85vh] max-w-xl overflow-y-auto">
            <DialogHeader>
              <DialogTitle>{mode ? ADD_ACCOUNT_DIALOG_META[mode].title : ""}</DialogTitle>
              <DialogDescription>
                {mode ? ADD_ACCOUNT_DIALOG_META[mode].description : ""}
              </DialogDescription>
            </DialogHeader>
            {mode === "assistant" ? (
              <TicketPanel
                accounts={accounts}
                poolId={targetPool}
                onDone={finish}
                onClose={() => {
                  toast.success("已关闭登录助手");
                  closeMode();
                }}
              />
            ) : mode === "manual" ? (
              <ManualPanel poolId={targetPool} onDone={finish} />
            ) : mode === "local" ? (
              <LocalPanel poolId={targetPool} onDone={finish} />
            ) : mode === "json" ? (
            <JsonPanel poolId={targetPool} onDone={finish} />
            ) : null}
          </DialogContent>
        </Dialog>
        {exportDialog}
      </DialogContent>
    </Dialog>
  );
}

type RefreshPointsResult = {
  ok?: boolean;
  refreshed?: { uid: string; ok: boolean; error?: string }[];
  /** buddy：刷新在后台进行，started 为 false 时表示没有开始新一轮，原因见 message */
  started?: boolean;
  message?: string;
};

function TicketPanel({
  accounts,
  poolId,
  onDone,
  onClose,
}: {
  accounts: Account[];
  poolId: string;
  onDone: () => void;
  onClose: () => void;
}) {
  const [ticket, setTicket] = useState<ImportCode | null>(null);
  const [pending, setPending] = useState(false);
  const [watching, setWatching] = useState(false);
  const baseline = useRef<Set<string>>(new Set());
  const startedRef = useRef(false);
  const queryClient = useQueryClient();

  useEffect(() => {
    if (!watching) return;
    const timer = window.setInterval(async () => {
      try {
        const data = await apiGet<AccountListResponse>("/accounts");
        const added = data.accounts.find((account) => !baseline.current.has(account.id));
        if (added) {
          setWatching(false);
          toast.success(`账号已添加：${accountDisplayName(added)}`);
          queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
          onDone();
        }
      } catch {
        // keep waiting; surface errors only on explicit actions
      }
    }, 3000);
    return () => window.clearInterval(timer);
  }, [watching, onDone, queryClient]);

  async function createTicket() {
    setPending(true);
    setWatching(false);
    setTicket(null);
    try {
      baseline.current = new Set(accounts.map((account) => account.id));
      // 池记在登录码上：助手回传的账号直接进这个池
      const data = await apiPost<ImportCode>("/accounts/import/code", {
        pool_id: poolId || undefined,
      });
      setTicket(data);
      setWatching(true);
      const link = document.createElement("a");
      link.href = data.oneclick_url;
      link.download = "many-mouth-login.bat";
      link.style.display = "none";
      document.body.appendChild(link);
      link.click();
      link.remove();
      toast.success("专属登录助手已下载，旧登录助手已作废");
    } catch (error) {
      toast.error(errorMessage(error, "生成登录助手失败"));
    } finally {
      setPending(false);
    }
  }

  // 二级弹窗每次打开只生成/下载一次，重新打开父弹窗不会自动触发
  useEffect(() => {
    if (startedRef.current) return;
    startedRef.current = true;
    void createTicket();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return (
    <div className="flex flex-col gap-4">
      {pending ? (
        <p className="flex items-center gap-1.5 text-xs text-muted">
          <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
          正在生成专属登录助手…
        </p>
      ) : ticket ? (
        <>
          <p className="text-xs text-muted">
            已下载专属登录助手；再次点击「登录助手」会生成新 bat 并作废当前助手。
          </p>
          <div className="flex items-center gap-2">
            <code className="min-w-0 flex-1 truncate rounded-field border border-border bg-card px-2 py-1.5 text-xs">
              {ticket.code}
            </code>
            <CopyButton
              value={ticket.code}
              tooltip="复制登录码"
              successMessage="已复制"
            />
          </div>
          <p className="text-xs text-muted">
            有效期至 {formatTime(ticket.expires_at)}，一次性使用。
          </p>
          {watching ? (
            <div className="flex items-center justify-between gap-3">
              <p className="flex items-center gap-1.5 text-xs text-muted">
                <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
                等待登录助手回传账号…（完成后自动关闭）
              </p>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="shrink-0"
                onClick={onClose}
              >
                关闭登录助手
              </Button>
            </div>
          ) : null}
        </>
      ) : (
        <p className="text-xs text-muted">
          点击「登录助手」会自动下载专属 bat，双击运行后完成登录。
        </p>
      )}
    </div>
  );
}

function ManualPanel({
  poolId,
  onDone,
}: {
  poolId: string;
  onDone: () => void;
}) {
  const [form, setForm] = useState({
    user_id: "",
    token: "",
    refresh_token: "",
    host: "",
  });
  const [pending, setPending] = useState(false);

  function update(key: keyof typeof form, value: string) {
    setForm((current) => ({ ...current, [key]: value }));
  }

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (!form.user_id.trim() || !form.token.trim()) {
      toast.error("UID 和 access_token 为必填项");
      return;
    }
    setPending(true);
    try {
      await apiPost("/accounts/import/manual", {
        user_id: form.user_id.trim(),
        token: form.token.trim(),
        refresh_token: form.refresh_token.trim() || undefined,
        host: form.host.trim() || undefined,
        pool_id: poolId || undefined,
      });
      toast.success("账号已导入");
      onDone();
    } catch (error) {
      toast.error(errorMessage(error, "导入失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <form className="flex flex-col gap-4" onSubmit={submit}>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="manual-user-id">UID user_id</Label>
        <Input
          id="manual-user-id"
          value={form.user_id}
          onChange={(event) => update("user_id", event.target.value)}
          placeholder="Trae 用户 ID"
        />
      </div>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="manual-token">access_token</Label>
        <Input
          id="manual-token"
          type="password"
          value={form.token}
          onChange={(event) => update("token", event.target.value)}
          placeholder="Cloud-IDE-JWT"
        />
      </div>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="manual-refresh">refresh_token（可选）</Label>
        <Input
          id="manual-refresh"
          type="password"
          value={form.refresh_token}
          onChange={(event) => update("refresh_token", event.target.value)}
          placeholder="用于自动续期"
        />
      </div>
      <details className="rounded-tile border border-border bg-canvas px-3 py-2 text-13">
        <summary className="cursor-pointer text-muted">设备信息（可选）</summary>
        <div className="mt-3 flex flex-col gap-1.5">
          <Label htmlFor="manual-host">Host</Label>
          <Input
            id="manual-host"
            value={form.host}
            onChange={(event) => update("host", event.target.value)}
            placeholder="https://api.trae.cn"
          />
        </div>
      </details>
      <Button type="submit" disabled={pending}>
        {pending ? (
          <>
            <LoaderCircle className="h-4 w-4 animate-spin" />
            导入中…
          </>
        ) : (
          "导入账号"
        )}
      </Button>
      <p className="text-xs text-muted">
        密钥与 token 仅用于本次提交，不写入本地存储或日志。
      </p>
    </form>
  );
}

function LocalPanel({
  poolId,
  onDone,
}: {
  poolId: string;
  onDone: () => void;
}) {
  const [path, setPath] = useState("");
  const [pending, setPending] = useState(false);

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    setPending(true);
    try {
      const data = await apiPost<{ created: number; updated: number }>(
        "/accounts/import/local",
        { path: path.trim(), pool_id: poolId || undefined },
      );
      toast.success(
        `已导入：新增 ${data.created} 个，更新 ${data.updated} 个`,
      );
      onDone();
    } catch (error) {
      toast.error(errorMessage(error, "导入失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <form className="flex flex-col gap-4" onSubmit={submit}>
      <p className="text-xs text-muted">
        读取本机 Trae CN 已登录账号的 storage.json；服务与 Trae 不在同一台机器时不可用，请改用登录助手。
      </p>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="local-path">Trae 用户目录（可选）</Label>
        <Input
          id="local-path"
          value={path}
          onChange={(event) => setPath(event.target.value)}
          placeholder="留空自动探测，例如 %APPDATA%\\Trae CN"
        />
      </div>
      <Button type="submit" disabled={pending}>
        {pending ? (
          <>
            <LoaderCircle className="h-4 w-4 animate-spin" />
            导入中…
          </>
        ) : (
          "读取本机账号"
        )}
      </Button>
    </form>
  );
}

function JsonPanel({
  poolId,
  onDone,
}: {
  poolId: string;
  onDone: () => void;
}) {
  const [accounts, setAccounts] = useState<unknown[] | null>(null);
  const [fileNames, setFileNames] = useState<string[]>([]);
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);
  const fileInputRef = useRef<HTMLInputElement>(null);

  async function pickFile(event: React.ChangeEvent<HTMLInputElement>) {
    const files = Array.from(event.target.files ?? []);
    event.target.value = "";
    setAccounts(null);
    setFileNames([]);
    setError("");
    if (files.length === 0) return;
    const merged: unknown[] = [];
    const names: string[] = [];
    const errors: string[] = [];
    for (const file of files) {
      try {
        const parsed = JSON.parse(await file.text());
        const list = Array.isArray(parsed)
          ? parsed
          : parsed && typeof parsed === "object" && Array.isArray((parsed as { accounts?: unknown }).accounts)
            ? (parsed as { accounts: unknown[] }).accounts
            : null;
        if (!list) {
          errors.push(`${file.name}：JSON 格式不正确，需要 accounts 数组`);
          continue;
        }
        if (list.length === 0) {
          errors.push(`${file.name}：JSON 中没有账号`);
          continue;
        }
        merged.push(...list);
        names.push(file.name);
      } catch (err) {
        errors.push(
          `${file.name}：JSON 解析失败（${errorMessage(err, "格式错误")}）`,
        );
      }
    }
    if (names.length === 0) {
      setError(errors[0] ?? "没有可导入的账号");
      return;
    }
    setAccounts(merged);
    setFileNames(names);
    if (errors.length > 0) setError(errors.join("；"));
  }

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (!accounts) {
      toast.error("请先选择 JSON 文件");
      return;
    }
    setPending(true);
    try {
      const data = await apiPost<{
        created: number;
        updated: number;
        failed: { index: number; error: string }[];
      }>("/accounts/import/json", {
        accounts,
        pool_id: poolId || undefined,
      });
      const failed = data.failed ?? [];
      if (failed.length) {
        toast.warning(
          `新增 ${data.created} 个，更新 ${data.updated} 个，失败 ${failed.length} 个：第 ${failed[0].index} 条 ${failed[0].error}`,
        );
      } else {
        toast.success(`已导入：新增 ${data.created} 个，更新 ${data.updated} 个`);
      }
      if (data.created + data.updated > 0) {
        onDone();
      } else {
        setError(`导入失败：${failed[0]?.error ?? "未知错误"}`);
      }
    } catch (error) {
      toast.error(errorMessage(error, "导入失败"));
    } finally {
      setPending(false);
    }
  }

  return (
    <form className="flex flex-col gap-4" onSubmit={submit}>
      <p className="text-xs text-muted">
        选择 trae-cn-import-flat 导出的 JSON 文件（可多选），可一次导入多个账号，并保留原设备信息。
      </p>
      <div className="flex flex-col gap-1.5">
        <Label>JSON 文件</Label>
        <input
          ref={fileInputRef}
          id="json-import-file"
          type="file"
          accept=".json,application/json"
          multiple
          className="hidden"
          onChange={pickFile}
        />
        <Button
          type="button"
          variant="outline"
          onClick={() => fileInputRef.current?.click()}
        >
          <FolderInput className="h-4 w-4" />
          {accounts ? "重新选择 JSON 文件" : "选择 JSON 文件"}
        </Button>
      </div>
      {accounts ? (
        <p className="text-xs text-muted">
          已选择{" "}
          {fileNames.length > 1
            ? `${fileNames.length} 个文件（${fileNames.join("、")}）`
            : fileNames[0]}
          ：共 {accounts.length} 个账号
        </p>
      ) : null}
      {error ? <p className="text-xs text-danger">{error}</p> : null}
      <Button type="submit" disabled={pending || !accounts}>
        {pending ? (
          <>
            <LoaderCircle className="h-4 w-4 animate-spin" />
            导入中…
          </>
        ) : (
          "导入 JSON"
        )}
      </Button>
    </form>
  );
}

type DeviceStatus = "registered" | "imported" | "unregistered" | "unknown";

type DeviceStatusRow = {
  account_id: string;
  label: string;
  username: string;
  account_status: string;
  device_status: DeviceStatus;
  device_id: string;
  device_name: string;
  device_model: string;
};

type DeviceStatusResponse = {
  ok: boolean;
  summary: {
    total: number;
    registered: number;
    imported: number;
    unregistered: number;
    unknown: number;
  };
  accounts: DeviceStatusRow[];
};

type DeviceRegisterResult = {
  account_id: string;
  label?: string;
  username?: string;
  ok: boolean;
  skipped?: boolean;
  device_status: string;
  device_id: string;
  error: string;
};

type DeviceRegisterResponse = {
  ok: boolean;
  results: DeviceRegisterResult[];
  summary: { total: number; ok: number; failed: number };
};

function deviceStatusLabel(status: DeviceStatus | string): string {
  if (status === "registered") return "已注册";
  if (status === "imported") return "导入设备";
  if (status === "unregistered") return "未注册";
  return "未确认";
}

function deviceStatusClass(status: DeviceStatus | string): string {
  if (status === "registered") return "text-success";
  if (status === "imported") return "text-accent";
  if (status === "unregistered") return "text-danger";
  return "text-warning";
}

function DeviceRegisterDialog({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const queryClient = useQueryClient();
  const [results, setResults] = useState<Record<string, DeviceRegisterResult>>({});
  const [running, setRunning] = useState(false);
  const [summary, setSummary] = useState("");
  const statusQuery = useQuery({
    queryKey: ["admin", "device-status"],
    queryFn: () => apiGet<DeviceStatusResponse>("/accounts/device-status"),
    enabled: open,
    refetchOnMount: "always",
  });

  useEffect(() => {
    if (!open) {
      setResults({});
      setSummary("");
    }
  }, [open]);

  const rows = statusQuery.data?.accounts ?? [];
  const summaryData = statusQuery.data?.summary;
  const pendingRows = rows.filter(
    (row) => row.device_status !== "registered" && row.device_status !== "imported",
  );

  async function register(ids: string[]) {
    if (!ids.length || running) return;
    setRunning(true);
    setSummary("");
    try {
      const data = await apiPost<DeviceRegisterResponse>(
        "/accounts/register-devices",
        { account_ids: ids, force: true },
      );
      const next: Record<string, DeviceRegisterResult> = {};
      for (const item of data.results ?? []) {
        next[item.account_id] = item;
      }
      setResults((current) => ({ ...current, ...next }));
      const ok = data.summary?.ok ?? 0;
      const failed = data.summary?.failed ?? 0;
      setSummary(
        `设备注册完成：成功 ${ok} / ${ids.length}${failed ? `，失败 ${failed}` : ""}`,
      );
      if (failed) {
        toast.error(`有 ${failed} 个账号设备注册失败`);
      } else {
        toast.success(`设备注册完成：${ok} 个账号`);
      }
      queryClient.invalidateQueries({ queryKey: ["admin", "device-status"] });
      queryClient.invalidateQueries({ queryKey: ["admin", "accounts"] });
    } catch (error) {
      toast.error(errorMessage(error, "设备注册失败"));
    } finally {
      setRunning(false);
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>设备注册</DialogTitle>
          <DialogDescription>
            检查账号的模拟设备注册状态；未注册账号可能触发上游 4011，可点「补注册」重新获取设备号。
          </DialogDescription>
        </DialogHeader>
        <div className="flex flex-wrap items-center gap-2 text-13">
          {statusQuery.isLoading ? (
            <span className="text-muted">检查中…</span>
          ) : summaryData ? (
            <>
              <span className="text-muted">共 {summaryData.total} 个账号</span>
              <Badge variant="success">已注册 {summaryData.registered}</Badge>
              {summaryData.imported > 0 ? (
                <Badge variant="accent">导入设备 {summaryData.imported}</Badge>
              ) : null}
              <Badge variant="danger">未注册 {summaryData.unregistered}</Badge>
              <Badge variant="warning">未确认 {summaryData.unknown}</Badge>
            </>
          ) : null}
          {statusQuery.error ? (
            <span className="text-danger">
              {errorMessage(statusQuery.error, "检查失败")}
            </span>
          ) : null}
        </div>
        <div className="max-h-[320px] overflow-y-auto overscroll-contain rounded-tile border border-border bg-canvas/40">
          {rows.length === 0 && !statusQuery.isLoading ? (
            <p className="p-3 text-xs text-muted">暂无账号</p>
          ) : (
            <div className="divide-y divide-border/70">
              {rows.map((row) => {
                const result = results[row.account_id];
                const ok = Boolean(result?.ok);
                const status = ok && !result?.skipped ? "registered" : row.device_status;
                const needsRegister =
                  status === "unregistered" || status === "unknown";
                return (
                  <div
                    key={row.account_id}
                    className="flex items-center justify-between gap-3 px-3 py-2.5"
                  >
                    <div className="min-w-0">
                      <p className="truncate text-13 text-ink">
                        {row.label || row.username || row.account_id}
                      </p>
                      <p className="truncate text-xs text-muted">
                        UID {row.username || "-"} · {row.device_name || "无设备档案"}
                        {row.device_id ? ` · ${row.device_id}` : ""}
                      </p>
                      {result && !result.ok && result.error ? (
                        <p className="mt-0.5 truncate text-xs text-danger">
                          {result.error}
                        </p>
                      ) : null}
                    </div>
                    <div className="flex shrink-0 items-center gap-2">
                      <span className={cn("text-13", deviceStatusClass(status))}>
                        {deviceStatusLabel(status)}
                      </span>
                      <Button
                        variant="outline"
                        className="h-7 px-2 text-12"
                        disabled={running}
                        onClick={() => register([row.account_id])}
                      >
                        {running ? "注册中…" : needsRegister ? "补注册" : "重注册"}
                      </Button>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
        <DialogFooter className="justify-between">
          {summary ? (
            <p className="text-13 text-muted">{summary}</p>
          ) : (
            <span />
          )}
          <div className="flex flex-wrap items-center justify-end gap-2">
            <DialogClose asChild>
              <Button variant="outline">关闭</Button>
            </DialogClose>
            <Button
              variant="outline"
              disabled={statusQuery.isFetching || running}
              onClick={() => statusQuery.refetch()}
            >
              {statusQuery.isFetching ? "检查中…" : "重新检查"}
            </Button>
            <Button
              disabled={running || pendingRows.length === 0}
              onClick={() => register(pendingRows.map((row) => row.account_id))}
            >
              {running ? "注册中…" : `补注册 ${pendingRows.length} 个`}
            </Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

type CheckinResult = {
  status: string;
  detail?: string;
};

type CheckinResponse = {
  ok: boolean;
  already?: boolean;
  claimed?: boolean;
  skipped?: boolean;
  risk?: boolean;
  code?: number | null;
  message?: string;
  rate_limited?: boolean;
  retry_in?: number;
};

function classifyCheckin(data: CheckinResponse, rotateDevice = true): CheckinResult {
  if (data.already) {
    return { status: "今日已签" };
  }
  if (data.skipped) {
    return { status: "已跳过", detail: data.message || "账号当前不可签到" };
  }
  if (data.ok && data.claimed) {
    return { status: "签到成功" };
  }
  if (data.rate_limited || data.code === 9074) {
    return {
      status: "限流中",
      detail: rotateDevice
        ? `签到设备号被上游限流，${data.retry_in ?? 15} 分钟后可再试，届时会自动更换设备号`
        : `签到设备号被上游限流，${data.retry_in ?? 15} 分钟后可再试`,
    };
  }
  return {
    status: "签到异常",
    detail: data.message || "签到失败",
  };
}

function checkinStatusClass(status: string): string {
  if (status === "签到成功") return "text-accent";
  if (status === "限流中" || status === "稍后重试") return "text-amber-600";
  if (status === "签到异常") return "text-red-600";
  if (status === "今日已签") return "text-[#B45309]";
  return "text-muted";
}

// 今天已有签到记录的账号：账号页据此显示已签，不再向上游查询
type CheckinToday = { ok: boolean; signed: string[] };

function CheckinDialog({
  open,
  onOpenChange,
  accounts,
  pools,
  onRunningChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  accounts: Account[];
  pools: AccountPool[];
  onRunningChange?: (running: boolean) => void;
}) {
  const { provider } = useProviderFilter();
  const queryClient = useQueryClient();
  const [state, setState] = useState<Record<string, CheckinResult>>({});
  const [running, setRunning] = useState(false);
  const [summary, setSummary] = useState("");
  const [signedToday, setSignedToday] = useState<string[]>([]);
  // 手动签到的范围：只列出并签到所选账号池里的账号，默认全部账号。
  // 它只影响左侧列表和「开始签到」，自动签到的范围由右侧各池开关决定
  const [scope, setScope] = useState(POOL_ALL);

  // 自动签到设置都收在这个弹窗里
  const [autoEnabled, setAutoEnabled] = useState(false);
  // 每日自动签到的两个时间段：每个时间段只签一半参与账号，剩下的留给下一个时间段
  const [autoTimes, setAutoTimes] = useState<[string, string]>(["09:00", "21:00"]);
  // 上次保存成功的两个时间段，输入到一半失焦时恢复成它
  const [savedAutoTimes, setSavedAutoTimes] = useState<[string, string]>(["09:00", "21:00"]);
  const [ungroupedEnabled, setUngroupedEnabled] = useState(true);
  const [poolEnabled, setPoolEnabled] = useState<Record<string, boolean>>({});
  const [poolBusy, setPoolBusy] = useState<Record<string, boolean>>({});
  const [poolDialogOpen, setPoolDialogOpen] = useState(false);
  const [autoStatus, setAutoStatus] = useState<CheckinAutoStatus | null>(null);
  const [autoMessage, setAutoMessage] = useState("");

  // 号池列表刷新后（新建、改名、切换开关）以最新数据为准
  useEffect(() => {
    setPoolEnabled((current) => {
      const next = Object.fromEntries(
        pools.map((pool) => [pool.id, pool.checkin_enabled]),
      );
      const keys = Object.keys(next);
      const unchanged =
        keys.length === Object.keys(current).length &&
        keys.every((key) => current[key] === next[key]);
      return unchanged ? current : next;
    });
  }, [pools]);

  const refreshAutoStatus = () =>
    apiGet<CheckinAutoStatus>("/checkin/auto")
      .then(setAutoStatus)
      .catch(() => undefined);

  // 今日已签以后台记录为准：自动签到完成后同步左上角计数与列表状态
  const refreshSignedToday = () =>
    apiGet<CheckinToday>("/checkin/today")
      .then((data) => {
        const signed = Array.isArray(data.signed) ? data.signed : [];
        setSignedToday(signed);
        setState((current) => {
          const next = { ...current };
          for (const id of signed) {
            const status = next[id]?.status;
            if (status === "签到中…" || status === "签到成功") continue;
            if (status !== "今日已签") next[id] = { status: "今日已签" };
          }
          const signedNow = new Set(signed);
          for (const id of Object.keys(next)) {
            if (next[id]?.status === "今日已签" && !signedNow.has(id)) delete next[id];
          }
          return next;
        });
      })
      .catch(() => undefined);

  // 手动签到在弹窗关闭后仍会继续，把运行状态同步给账号页的「每日签到」按钮
  useEffect(() => {
    onRunningChange?.(running);
  }, [running, onRunningChange]);

  useEffect(() => () => onRunningChange?.(false), [onRunningChange]);

  // 弹窗打开时读一次自动签到设置、今天已签的账号和自动签到状态；打开期间定时刷新，
  // 后台自动签到完成后左上角计数、列表状态与自动签到状态都能实时更新。
  // 关闭弹窗不会清空手动签到的进度与结果，重新打开仍能看到当前签到状态。
  useEffect(() => {
    setPoolDialogOpen(false);
    if (!open) return;
    let cancelled = false;
    setAutoMessage("");
    void queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
    apiGet<{ settings?: AutoCheckinSettings }>("/settings")
      .then((data) => {
        if (cancelled) return;
        setAutoEnabled(Boolean(data.settings?.checkin_auto));
        const times = parseCheckinTimes(data.settings?.checkin_auto_time);
        setAutoTimes(times);
        setSavedAutoTimes(times);
        setUngroupedEnabled(data.settings?.checkin_ungrouped !== false);
      })
      .catch(() => undefined);
    void refreshSignedToday();
    void refreshAutoStatus();
    const poll = window.setInterval(() => {
      if (cancelled) return;
      void refreshSignedToday();
      void refreshAutoStatus();
    }, 15_000);
    return () => {
      cancelled = true;
      window.clearInterval(poll);
    };
  }, [open]);

  const scopedAccounts = useMemo(
    () =>
      scope === POOL_ALL
        ? accounts
        : scope === POOL_NONE
          ? accounts.filter((account) => !account.pool_id)
          : accounts.filter((account) => account.pool_id === scope),
    [accounts, scope],
  );
  const signedSet = useMemo(() => new Set(signedToday), [signedToday]);
  const signedHere = useMemo(
    () => scopedAccounts.filter((account) => signedSet.has(account.id)),
    [scopedAccounts, signedSet],
  );
  const allSigned =
    scopedAccounts.length > 0 && signedHere.length === scopedAccounts.length;
  // 自动签到参与范围：未分组算一个分组，加上各个账号池
  const excludedPoolNames = useMemo(
    () => [
      ...(ungroupedEnabled ? [] : ["未分组"]),
      ...pools
        .filter((pool) => !(poolEnabled[pool.id] ?? pool.checkin_enabled))
        .map((pool) => pool.name),
    ],
    [ungroupedEnabled, pools, poolEnabled],
  );
  const totalPoolGroups = pools.length + 1;
  const enabledPoolGroups = totalPoolGroups - excludedPoolNames.length;

  function reportAutoFailure(error: unknown) {
    setAutoMessage(errorMessage(error, "保存失败"));
  }

  async function toggleAuto(next: boolean) {
    const previous = autoEnabled;
    setAutoEnabled(next);
    try {
      await apiPatch("/settings", { values: { checkin_auto: next } });
      setAutoMessage("");
      await refreshAutoStatus();
    } catch (error) {
      setAutoEnabled(previous);
      reportAutoFailure(error);
    }
  }

  // 两个时间段都填完整了才保存；只改其中一格时另一格用当前值
  async function changeAutoTime(index: 0 | 1, value: string) {
    const next: [string, string] = index === 0 ? [value, autoTimes[1]] : [autoTimes[0], value];
    setAutoTimes(next);
    if (!CHECKIN_TIME_PATTERN.test(next[0]) || !CHECKIN_TIME_PATTERN.test(next[1])) return;
    try {
      await apiPatch("/settings", { values: { checkin_auto_time: formatCheckinTimes(next) } });
      setSavedAutoTimes(next);
      setAutoMessage("");
      await refreshAutoStatus();
    } catch (error) {
      reportAutoFailure(error);
    }
  }

  async function toggleUngrouped(next: boolean) {
    const previous = ungroupedEnabled;
    setUngroupedEnabled(next);
    setPoolBusy((current) => ({ ...current, [POOL_NONE]: true }));
    try {
      await apiPatch("/settings", { values: { checkin_ungrouped: next } });
      setAutoMessage("");
      await refreshAutoStatus();
    } catch (error) {
      setUngroupedEnabled(previous);
      reportAutoFailure(error);
    } finally {
      setPoolBusy((current) => {
        const copy = { ...current };
        delete copy[POOL_NONE];
        return copy;
      });
    }
  }

  async function togglePool(poolId: string, next: boolean) {
    const previous = poolEnabled[poolId] ?? true;
    setPoolEnabled((current) => ({ ...current, [poolId]: next }));
    setPoolBusy((current) => ({ ...current, [poolId]: true }));
    try {
      await apiPatch(`/pools/${poolId}`, { checkin_enabled: next });
      setAutoMessage("");
      await refreshAutoStatus();
      void queryClient.invalidateQueries({ queryKey: ["admin", "pools"] });
    } catch (error) {
      setPoolEnabled((current) => ({ ...current, [poolId]: previous }));
      reportAutoFailure(error);
    } finally {
      setPoolBusy((current) => {
        const copy = { ...current };
        delete copy[poolId];
        return copy;
      });
    }
  }

  async function start() {
    // 今天已有记录的账号不再询问上游，直接计入已签
    const pending = scopedAccounts.filter((account) => !signedSet.has(account.id));
    if (pending.length === 0) return;
    setRunning(true);
    setSummary("");
    const next: Record<string, CheckinResult> = Object.fromEntries(
      signedHere.map((account) => [account.id, { status: "今日已签" }]),
    );
    for (const [index, account] of pending.entries()) {
      setState((current) => ({
        ...current,
        [account.id]: { status: "签到中…" },
      }));
      try {
        const data = await apiPost<CheckinResponse>(
          "/activity/checkin/account",
          { account_id: account.id },
        );
        next[account.id] = classifyCheckin(data, provider !== "buddy");
      } catch (error) {
        next[account.id] = {
          status: "签到异常",
          detail: errorMessage(error, "签到失败"),
        };
      }
      setState((current) => ({
        ...current,
        [account.id]: next[account.id],
      }));
      // 手动签到相邻账号之间默认 5-10 秒随机抖动（被跳过的账号没请求上游，不用等）。
      if (index < pending.length - 1 && next[account.id].status !== "已跳过") {
        await manualCheckinSleep();
      }
    }
    setRunning(false);
    setSignedToday((current) =>
      Array.from(
        new Set([
          ...current,
          ...pending
            .filter(
              (account) =>
                next[account.id].status === "签到成功" ||
                next[account.id].status === "今日已签",
            )
            .map((account) => account.id),
        ]),
      ),
    );
    const success = Object.values(next).filter(
      (item) => item.status === "签到成功" || item.status === "今日已签",
    ).length;
    setSummary(`签到成功 ${success} / ${scopedAccounts.length} 个账号`);
    void refreshAutoStatus();
    void refreshSignedToday();
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="flex h-[min(85vh,680px)] max-w-4xl flex-col overflow-y-hidden">
        <DialogHeader>
          {/* （已签数/总数）已签：已签数标绿，其余沿用标题的黑色 */}
          <DialogTitle>
            每日签到
            <span className="ml-2 text-13 font-normal text-ink">
              （<span className="text-accent">{signedHere.length}</span>/{scopedAccounts.length}）{signedHere.length > 0 ? "已签" : "未签"}
            </span>
          </DialogTitle>
          <DialogDescription>
            查看各账号的今日签到状态并手动补签；可开启每日自动签到并设置时间段，每时段签一半账号，参与范围在「参与自动签到的号池」调整。
          </DialogDescription>
        </DialogHeader>
        <div className="grid min-h-0 flex-1 gap-4 max-md:overflow-y-auto md:grid-cols-[minmax(0,1fr)_350px]">
          <section className="flex min-h-0 min-w-0 flex-col gap-3 rounded-tile border border-border bg-canvas/40 p-3">
            <div className="flex items-center justify-between gap-2">
              <p className="text-13 font-medium text-ink">手动签到</p>
              {/* 手动签到的范围；自动签到由右侧各账号池开关决定 */}
              <Select value={scope} onValueChange={setScope}>
                <SelectTrigger className="w-36 shrink-0" aria-label="签到号池">
                  <SelectValue placeholder="号池" />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={POOL_ALL}>全部账号</SelectItem>
                  <SelectItem value={POOL_NONE}>未分组</SelectItem>
                  {pools.map((pool) => (
                    <SelectItem key={pool.id} value={pool.id}>
                      {pool.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain rounded-tile border border-border bg-card">
              {scopedAccounts.length === 0 ? (
                <p className="px-3 py-6 text-center text-13 text-muted">该号池下没有账号</p>
              ) : null}
              <div className="divide-y divide-border/70">
                {scopedAccounts.map((account) => {
                  const result = state[account.id];
                  return (
                    <div
                      key={account.id}
                      className="flex items-start justify-between gap-3 px-3 py-2.5"
                    >
                      <div className="min-w-0">
                        <p className="truncate text-13 text-ink">
                          {accountDisplayName(account)}
                        </p>
                        {result?.detail ? (
                          <Hint label={result.detail}>
                            <p className="mt-0.5 truncate text-xs text-muted">
                              {result.detail}
                            </p>
                          </Hint>
                        ) : null}
                      </div>
                      <span
                        className={cn(
                          "shrink-0 text-13",
                          checkinStatusClass(result?.status || "待签到"),
                        )}
                      >
                        {result?.status || "待签到"}
                      </span>
                    </div>
                  );
                })}
              </div>
            </div>
          </section>
          <section className="flex min-h-0 min-w-0 flex-col gap-3 overflow-y-auto overscroll-contain rounded-tile border border-border bg-canvas/40 p-3">
            <div>
              <p className="text-13 font-medium text-ink">自动签到</p>
              <p className="mt-0.5 text-xs text-muted">
                每天按设定时段为参与的启用账号签到，每时段签一半，其余留给下一时段；当天未签成的每 30 分钟补签一次，至 23:30。
              </p>
            </div>
            <div className="flex items-center justify-between gap-3 rounded-tile border border-border bg-card px-3 py-2.5">
              <div>
                <p className="text-13 text-ink">每日自动签到</p>
                <p className="mt-0.5 text-xs text-muted">
                  {provider === "buddy"
                    ? "被上游限流的账号会冷却 15 分钟"
                    : "被上游限流的账号会冷却 15 分钟并自动更换设备号"}
                </p>
              </div>
              <Switch
                checked={autoEnabled}
                onCheckedChange={(next) => void toggleAuto(next)}
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="checkin-auto-time-1">每日签到时间段（每个时间段只签一半账号）</Label>
              <div className="grid grid-cols-2 gap-2">
                {([0, 1] as const).map((index) => (
                  <div key={index} className="flex flex-col gap-1">
                    <span className="text-xs text-muted">时间段 {index + 1}</span>
                    <Input
                      id={`checkin-auto-time-${index + 1}`}
                      type="time"
                      value={autoTimes[index]}
                      onChange={(event) => void changeAutoTime(index, event.target.value)}
                      onBlur={() => {
                        if (!CHECKIN_TIME_PATTERN.test(autoTimes[index])) {
                          setAutoTimes((current) =>
                            index === 0 ? [savedAutoTimes[0], current[1]] : [current[0], savedAutoTimes[1]],
                          );
                        }
                      }}
                    />
                  </div>
                ))}
              </div>
            </div>
            <div className="flex flex-col gap-1.5">
              <Button
                variant="outline"
                className="w-full justify-between"
                onClick={() => setPoolDialogOpen(true)}
              >
                <span>参与自动签到的号池</span>
                <span className="text-xs text-muted">
                  {enabledPoolGroups}/{totalPoolGroups} 已启用
                </span>
              </Button>
              {excludedPoolNames.length === 0 ? (
                <p className="text-xs text-muted">
                  未分组与全部账号均参与自动签到。
                </p>
              ) : null}
            </div>
            {autoMessage ? <p className="text-xs text-danger">{autoMessage}</p> : null}
            <AutoCheckinStatusLines status={autoStatus} />
          </section>
        </div>
        <DialogFooter>
          {summary ? (
            <p className="mr-auto self-center text-13 text-muted">{summary}</p>
          ) : null}
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            关闭
          </Button>
          <Button
            onClick={start}
            disabled={running || scopedAccounts.length === 0 || allSigned}
          >
            {running ? "签到中…" : allSigned ? "今日已签" : "开始签到"}
          </Button>
        </DialogFooter>
        {/* 嵌套弹窗要渲染在父弹窗内容里面，否则父弹窗会把焦点移动当成点到外面而关闭 */}
        <PoolScopeDialog
          open={poolDialogOpen}
          onOpenChange={setPoolDialogOpen}
          accounts={accounts}
          pools={pools}
          signedToday={signedToday}
          poolEnabled={poolEnabled}
          ungroupedEnabled={ungroupedEnabled}
          poolBusy={poolBusy}
          onTogglePool={(poolId, next) => void togglePool(poolId, next)}
          onToggleUngrouped={(next) => void toggleUngrouped(next)}
        />
      </DialogContent>
    </Dialog>
  );
}

type AutoCheckinSettings = {
  checkin_auto?: boolean;
  checkin_auto_time?: string;
  checkin_ungrouped?: boolean;
};

function PoolCheckinRow({
  label,
  total,
  signed,
  checked,
  disabled,
  onCheckedChange,
}: {
  label: string;
  total: number;
  signed: number;
  checked: boolean;
  disabled?: boolean;
  onCheckedChange: (checked: boolean) => void;
}) {
  return (
    <div className="flex items-center justify-between gap-3 px-3 py-2">
      <div className="min-w-0">
        <p className="truncate text-13 text-ink">{label}</p>
        <p className="mt-0.5 text-xs text-muted">
          {total} 个账号 · 今日已签 {signed}
        </p>
      </div>
      <Switch
        checked={checked}
        disabled={disabled}
        onCheckedChange={onCheckedChange}
        aria-label={`${label}参与自动签到`}
      />
    </div>
  );
}

function PoolScopeDialog({
  open,
  onOpenChange,
  accounts,
  pools,
  signedToday,
  poolEnabled,
  ungroupedEnabled,
  poolBusy,
  onTogglePool,
  onToggleUngrouped,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  accounts: Account[];
  pools: AccountPool[];
  signedToday: string[];
  poolEnabled: Record<string, boolean>;
  ungroupedEnabled: boolean;
  poolBusy: Record<string, boolean>;
  onTogglePool: (poolId: string, next: boolean) => void;
  onToggleUngrouped: (next: boolean) => void;
}) {
  const signedSet = new Set(signedToday);
  const ungroupedAccounts = accounts.filter((account) => !account.pool_id);
  const ungroupedSigned = ungroupedAccounts.filter((account) =>
    signedSet.has(account.id),
  ).length;
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle>参与自动签到的号池</DialogTitle>
          <DialogDescription>
            关闭后该池账号不参与自动签到，手动签到不受影响。
          </DialogDescription>
        </DialogHeader>
        <div className="max-h-[320px] overflow-y-auto overscroll-contain rounded-tile border border-border bg-canvas/40">
          <div className="divide-y divide-border/70">
            <PoolCheckinRow
              label="未分组"
              total={ungroupedAccounts.length}
              signed={ungroupedSigned}
              checked={ungroupedEnabled}
              disabled={Boolean(poolBusy[POOL_NONE])}
              onCheckedChange={onToggleUngrouped}
            />
            {pools.map((pool) => {
              const members = accounts.filter(
                (account) => account.pool_id === pool.id,
              );
              const signed = members.filter((account) =>
                signedSet.has(account.id),
              ).length;
              return (
                <PoolCheckinRow
                  key={pool.id}
                  label={pool.name}
                  total={members.length}
                  signed={signed}
                  checked={poolEnabled[pool.id] ?? pool.checkin_enabled}
                  disabled={Boolean(poolBusy[pool.id])}
                  onCheckedChange={(next) => onTogglePool(pool.id, next)}
                />
              );
            })}
          </div>
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            关闭
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function AutoCheckinStatusLines({ status }: { status: CheckinAutoStatus | null }) {
  if (!status) {
    return <p className="text-xs text-muted">正在读取自动签到状态…</p>;
  }
  const last = status.last;
  return (
    <div className="space-y-1 text-xs text-muted">
      {!status.time_valid ? (
          <p className="text-danger">签到时间段格式无效，自动签到未运行，请改为 HH:MM。</p>
      ) : null}
      {status.enabled && status.next_run ? (
        <p>
          {status.running ? "正在签到…" : `下次签到：${formatClock(status.next_run)}`}
        </p>
      ) : (
        <p>自动签到未开启，可在上方开启。</p>
      )}
      {typeof status.skipped === "number" && status.skipped > 0 ? (
        <p>当前有 {status.skipped} 个启用账号不参与自动签到。</p>
      ) : null}
      {last ? (
        <p>
          上次（{formatClock(last.at)}）：已签 {last.signed} · 限流 {last.rate_limited} · 失败{" "}
          {last.failed} · 共 {last.total}
          {last.skipped ? ` · 排除 ${last.skipped}` : ""}
        </p>
      ) : (
        <p>尚未运行。</p>
      )}
      {status.enabled && status.pending.length > 0 && !status.running ? (
        <p>还有 {status.pending.length} 个账号未签成，冷却期满后自动补签。</p>
      ) : null}
    </div>
  );
}
