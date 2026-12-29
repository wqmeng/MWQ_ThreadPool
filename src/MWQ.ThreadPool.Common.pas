unit MWQ.ThreadPool.Common;

interface

uses
  {$IFDEF MSWINDOWS}
  Winapi.Windows,
  {$ENDIF}
  System.Classes,
  System.SysUtils,
  System.SyncObjs,
  System.Generics.Collections,
  MWQ.ThreadPool.CPUUsage,
  MWQ.LogBridge,
  MWQ.LogBridge.ICommonLogger,
  MWQ.LogBridge.LockDiagnostics;

const
  PRIORITY_MAX = 7;
  CPU_BASE_LIMIT = 75; // %
  CPU_BURST_LIMIT = 60; // %

type
  TWorkerKind = (wkBase, wkDynamic, wkBurst, wkQuota);
  TWorkerState = (wsIdle, wsBusy, wsStopping);

  TWorkerInfo = record
    Kind: TWorkerKind;
    LastActiveTick: UInt64;
  end;

  TTaskKindConfig = record
    Name: string;
    MaxWorkers: Integer;
    RateCapacity: Int64;
    RateRefillPerSec: Int64;
    DefaultPriority: Byte;
  end;

  TTaskStatus = (tsPending, tsRunning, tsSucceeded, tsFailed, tsCanceled);

  TTaskResult = (trSucceeded, trFailed, trCanceled);

  TSimpleTaskFunc = reference to function: Boolean;
  TMetricKind = (mkEnqueued, mkStarted, mkCompleted, mkFailed, mkExpired);

  IThreadTask = interface
    ['{E43A9C91-0B5F-4D99-AF13-7EAC4D4F0001}']
    function Key: UIntPtr;
    function Owner: UIntPtr;
    function Kind: Integer;
    function Priority: Byte;
    function DeadlineTick: UInt64;
    procedure Run;
    function TaskDone: Boolean;
    function CanRetry: Boolean;
    procedure Cancel;
    function IsCancelled: Boolean;
    procedure Cleanup;
    function Context: TObject;
  end;

  TThreadPoolMetrics = record
    Enqueued: Int64;
    Started: Int64;
    Completed: Int64;
    Failed: Int64;
    Retried: Int64;
    Canceled: Int64;
    Dropped: Int64;
    Throttled: Int64;
    QuotaDenied: Int64;
    Expired: Int64;
    Requeued: Int64;

    RunnableQueue: Integer; // Normal
    QuotaQueue: Int64; // Quota
    QueueDepth: Int64; // Total

    ExecTimeUsTotal: Int64;
  end;

  TThreadPoolWorkerStats = record
    MinWorkers, MaxWorkers: Integer;
    TotalWorkers: Integer;
    BusyWorkers: Integer;
    IdleWorkers: Integer;
    BaseWorkers: Integer;
    QuotaWorkers: Integer;
    DynamicWorkers: Integer;
    BurstWorkers: Integer;
  end;

  PThreadPoolMetrics = ^TThreadPoolMetrics;

  TKindRateLimiter = record
    Capacity: Int64;
    Tokens: Int64;
    RefillPerSec: UInt64;
    LastTick: UInt64;
  end;

  TOnTaskFinished =
      procedure(
          const ATask: IThreadTask;
          const AResult: TTaskResult;
          const ARetryCount: Integer;
          const AExecTimeUs: UInt64
      ) of object;

  TOnTaskExcept = procedure(Sender: TObject; const ATask: IThreadTask) of object;

  TCommonThreadPool = class
  private
    class var
      FInstance: TCommonThreadPool;
      FGlobalStopping: Integer;

  private
    type
      TKeyLock = class
      public
        Lock: TLightweightMREW;
      end;

      TWorker = class(TThread)
      private
        FOwner: TCommonThreadPool;
        FState: TWorkerState;
        FKind: TWorkerKind;
        FTaskKind: Integer;
        FLastActiveTick: UInt64;
        FExitEvent: TEvent;
        procedure SetState(AState: TWorkerState);
      protected
        procedure Execute; override;
      public
        constructor Create(AOwner: TCommonThreadPool);
        destructor Destroy; override;
        procedure SignalExit;
      public
        property State: TWorkerState read FState write FState;
        property LastActiveTick: UInt64 read FLastActiveTick;
      end;

  private
    FTaskKinds: TDictionary<Integer, TTaskKindConfig>;
    FBurstWorkers: TArray<TWorker>;
    FWorkers: TArray<TWorker>;
    FStopping: Boolean; // transition state
    FStopped: Boolean; // fully stopped
    FAcceptingStopped: Boolean; // reject new work while existing work drains

    FQueues: array[0..PRIORITY_MAX] of TQueue<IThreadTask>;
    FQueueLocks: array[0..PRIORITY_MAX] of TCriticalSection;
    FTaskAvailableEvent: TEvent; // Auto-reset 唤醒提示
    FQueueDepth: Integer;
    FQueueQuota: Integer;

    FKeyLocks: TObjectDictionary<UIntPtr, TKeyLock>;
    FKeyLockCS: TCriticalSection;

    FMetrics: TDictionary<Integer, PThreadPoolMetrics>;
    FMetricsCS: TCriticalSection;

    FRateLimiters: TDictionary<Integer, TKindRateLimiter>;
    FRateCS: TCriticalSection;

    FActiveByKind: TDictionary<Integer, Integer>;
    FQuotaByKind: TDictionary<Integer, Integer>;
    FQuotaCS: TCriticalSection;
    FQuotaQueues: TDictionary<Integer, TQueue<IThreadTask>>;
    FQuotaQueueCS: TDictionary<Integer, TCriticalSection>;

    FMinWorkers: Integer;
    FMaxWorkers: Integer;
    FBurstLimit: Integer;
    FIdleTimeoutMs: Cardinal;

    FWorkersBurst: Integer;
    FWorkersTotal: Integer;
    FWorkersBusy: Integer;
    FWorkersIdle: Integer;

    FBaseCount, FDynamicCount, FQuotaCount: Integer;
    FWorkerCS: TCriticalSection;
    FDropTaskOnThrottle: Boolean;
    FMaxRetry: Integer;

    FOnTaskFinished: TOnTaskFinished;

    FCPU: TCPUUsageMonitor;
    FUseCpuUsage: Boolean;
    FCachedCpu: Single;
    FLastCpuSampleTick: UInt64;
    FOnTaskExcept: TOnTaskExcept;

    function GetKind(const Task: IThreadTask): Integer;

    function EnterKey(Key: UIntPtr): TKeyLock;
    procedure LeaveKey(const ALock: TKeyLock; Key: UIntPtr);

    function AllowByRate(Kind: Integer): Boolean;
    function TryEnterKind(Kind: Integer): Boolean;
    procedure LeaveKind(Kind: Integer);

    procedure WakeupIdleWorkerIfNeeded;

    procedure IncMetric(Kind: Integer; var Field: Int64; Delta: Int64 = 1);
    procedure _RegisterTaskKind(
        AKind: Integer;
        const AName: string;
        MaxWorkers: Integer;
        RateCapacity: Int64;
        RateRefillPerSec: Int64;
        DefaultPriority: Byte
    );
    procedure _CancelByOwner(Owner: UIntPtr);
    function _GetWorkerStats: TThreadPoolWorkerStats;
    function IsKindRegistered(AKind: Integer): Boolean;
    procedure EnqueueRunnableTask(const Task: IThreadTask);
    function DequeueRunnableTask: IThreadTask;
    function DequeueRunnableTaskMinPriority(MinPriority: Integer): IThreadTask;
    function TryTakeQuotaTaskAny(out AReservedKind: Integer): IThreadTask;
    function TryTakeQuotaTaskByKind(Kind: Integer; out AReservedKind: Integer): IThreadTask;
    procedure EnqueueQuotaTask(const Task: IThreadTask);
    procedure OnBurstWorkerExit(Worker: TWorker);
    function HasKindQuota(Kind: Integer): Boolean;
    function HasEligibleQuotaTask: Boolean;
    procedure SpawnWorker;
    procedure RetireIdleWorker;
    procedure SpawnBurstWorker;
    procedure DoTaskFinished(
        const ATask: IThreadTask;
        const AResult: TTaskResult;
        const ARetryCount: Integer;
        const AExecTimeUs: UInt64
    );
    procedure DoTaskExcept(const ATask: IThreadTask);

    procedure UpdateCpuUsage;
    function CpuAllowsScaleUp(Limit: Integer): Boolean;
    procedure SetUseCpuUsage(const Value: Boolean);
    procedure _Stop(Wait: Boolean = True);
    function RetireSelf(AWorker: TWorker): Boolean;
  protected
  public
    class function GetInstance: TCommonThreadPool;

    class procedure EnqueueTask(const Task: IThreadTask); static;
    class procedure EnqueueProc(
        const AFunc: TFunc<Boolean>;
        APriority: Byte = 0;
        AKind: Integer = 0;
        ATaskOwner: UIntPtr = 0;
        AKey: UIntPtr = 0;
        ADeadlineTick: UInt64 = 0;
        ACanRetry: Boolean = False;
        AContext: TObject = nil;
        const AContextLease: IInterface = nil
    ); static;
    class procedure RegisterTaskKind(
        AKind: Integer;
        const AName: string;
        MaxWorkers: Integer;
        RateCapacity, RateRefillPerSec: Int64;
        DefaultPriority: Byte = 0
    ); static;
    class procedure CancelByOwner(Owner: UIntPtr); static;
    // 2. 静态类方法（仅供无实例代码访问单例使用）
    class function GetWorkerStats: TThreadPoolWorkerStats;
    class function GetMetricsSummary: TThreadPoolMetrics; static;
    class procedure StopAccepting;
    class procedure Stop(Wait: Boolean = True);
    class function IsStopped: Boolean;
    class function GetTaskKindName(AKind: Integer): string;
    class function GetTaskKindConfig(AKind: Integer; out Cfg: TTaskKindConfig): Boolean;
  public
    constructor Create(WorkerCount: Integer);
    destructor Destroy; override;

    procedure Enqueue(const Task: IThreadTask; const IsRequeue: Boolean = False);
    procedure EnqueueFunc(
        const AFunc: TFunc<Boolean>;
        APriority: Byte = 0;
        AKind: Integer = 0;
        ATaskOwner: UIntPtr = 0;
        AKey: UIntPtr = 0;
        ADeadlineTick: UInt64 = 0;
        ACanRetry: Boolean = False;
        AContext: TObject = nil;
        const AContextLease: IInterface = nil
    );

    procedure SetRateLimit(Kind: Integer; Capacity, RefillPerSec: Int64);
    procedure SetKindQuota(Kind: Integer; MaxWorkers: Integer);
    procedure RegisterKind(
        AKind: Integer;
        const AName: string;
        MaxWorkers: Integer;
        RateCapacity, RateRefillPerSec: Int64;
        DefaultPriority: Byte = 0
    );

    procedure CheckScale;
    function MetricsSnapshot: TDictionary<Integer, PThreadPoolMetrics>;
    procedure CancelByKey(Key: UIntPtr);
    procedure AddMetrics(var Dst: TThreadPoolMetrics; const Src: TThreadPoolMetrics);
    function GetMetricsSummaryInternal: TThreadPoolMetrics;
    function GetMetricsByKind: TDictionary<Integer, TThreadPoolMetrics>;
    function GetKindConfig(const AKind: Integer; out KindCfg: TTaskKindConfig): Boolean;
    function GetMetricsForKind(Kind: Integer; out Metrics: TThreadPoolMetrics): Boolean;
    function AvgExecTimeUs(const M: TThreadPoolMetrics): Double;
    function DumpThreadPoolStats: string;

    // 1. 实例专用的统计方法（方法名避免与 class 静态方法完全重名，彻底防止编译器误绑）
    function GetStats: TThreadPoolWorkerStats;
    function GetMetrics: TThreadPoolMetrics;

    property MinWorkers: Integer read FMinWorkers write FMinWorkers;
    property MaxWorkers: Integer read FMaxWorkers write FMaxWorkers;
    property QueueDepth: Integer read FQueueDepth;
    property BurstLimit: Integer read FBurstLimit write FBurstLimit;
    property IdleTimeoutMs: Cardinal read FIdleTimeoutMs write FIdleTimeoutMs;
    property MaxRetry: Integer read FMaxRetry write FMaxRetry;
    property CurrentCpuUsage: Single read FCachedCpu;
    property UseCpuUsage: Boolean read FUseCpuUsage write SetUseCpuUsage;
    property DropTaskOnThrottle: Boolean read FDropTaskOnThrottle write FDropTaskOnThrottle;
    property Stopped: Boolean read FStopped;
    property OnTaskFinished: TOnTaskFinished read FOnTaskFinished write FOnTaskFinished;
    property OnTaskExcept: TOnTaskExcept read FOnTaskExcept write FOnTaskExcept;
  end;

  TAnonymousThreadTask = class(TInterfacedObject, IThreadTask)
  private
    FSuccess: Boolean;
    FFunc: TFunc<Boolean>;
    FPriority: Byte;
    FKind: Integer;
    FKey: UIntPtr;
    FOwner: UIntPtr;
    FCanceled: Boolean;
    FCanRetry: Boolean;
    FDone: Boolean;
    FDeadlineTick: UInt64;
    FContext: TObject;
    FContextLease: IInterface;
  public
    constructor Create(
        const AFunc: TFunc<Boolean>;
        APriority: Byte;
        AKind: Integer;
        AOwner, AKey: UIntPtr;
        ADeadlineTick: UInt64;
        ACanRetry: Boolean;
        AContext: TObject;
        const AContextLease: IInterface
    );
    destructor Destroy; override;
    function Key: UIntPtr;
    function Owner: UIntPtr;
    function Priority: Byte;
    function DeadlineTick: UInt64;
    procedure Run;
    function TaskDone: Boolean;
    function CanRetry: Boolean;
    procedure Cancel;
    function IsCancelled: Boolean;
    procedure Cleanup;
    function Kind: Integer;
    function Context: TObject;
  end;

  TMWQThreadPool = TCommonThreadPool;

function BackoffMs(Retry: Integer): Integer;

implementation

uses
  System.Math;

// ---------------------------- UTILITIES ----------------------------

function BackoffMs(Retry: Integer): Integer;
begin
  Result := Min(5 + Retry * Retry * 10, 500);
end;

// ---------------------------- WORKER ----------------------------

constructor TCommonThreadPool.TWorker.Create(AOwner: TCommonThreadPool);
begin
  inherited Create(True);
  FreeOnTerminate := False;
  FOwner := AOwner;
  FState := wsIdle;
  FKind := wkBase;
  FLastActiveTick := TThread.GetTickCount64;
  // ManualReset = True, 确保触发后始终保持信号状态直到线程终止
  FExitEvent := TEvent.Create(nil, True, False, '');
end;

destructor TCommonThreadPool.TWorker.Destroy;
begin
  FExitEvent.Free;
  inherited Destroy;
end;

procedure TCommonThreadPool.TWorker.SignalExit;
begin
  Terminate;
  if Assigned(FExitEvent) then
    FExitEvent.SetEvent;
end;

procedure TCommonThreadPool.TWorker.SetState(AState: TWorkerState);
begin
  if FState = AState then
    Exit;

  TLockDiagnostics.CriticalSectionEnter(FOwner.FWorkerCS, 'TCommonThreadPool.Worker');
  try
    case FState of
      wsIdle: begin
        Dec(FOwner.FWorkersIdle);
        if FOwner.FWorkersIdle < 0 then
          FOwner.FWorkersIdle := 0;
      end;
      wsBusy: begin
        Dec(FOwner.FWorkersBusy);
        if FOwner.FWorkersBusy < 0 then
          FOwner.FWorkersBusy := 0;
      end;
    end;

    case AState of
      wsIdle: Inc(FOwner.FWorkersIdle);
      wsBusy: Inc(FOwner.FWorkersBusy);
    end;

    FState := AState;
    if FState = wsIdle then begin
      if Self.FKind = wkQuota then begin
        Self.FKind := wkBase;
        Dec(FOwner.FQuotaCount);
        Inc(FOwner.FBaseCount);
      end;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FOwner.FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

{$IFDEF DEBUG}
function WorkerKindToStr(K: TWorkerKind): string;
begin
  case K of
    wkBase: Result := 'Base';
    wkDynamic: Result := 'Dynamic';
    wkQuota: Result := 'Quota';
    wkBurst: Result := 'Burst';
  else
    Result := 'Unknown';
  end;
end;
{$ENDIF}

procedure TCommonThreadPool.TWorker.Execute;
var
{$IFDEF MSWINDOWS}
  WaitHandles: array[0..1] of THandle;
  WaitRes: DWORD;
{$ELSE}
  LWaitStart: UInt64;
  LWaitSlice: Cardinal;
  LWaitResult: TWaitResult;
{$ENDIF}
  Task: IThreadTask;
  LRetry: Integer;
  StartTick, Latency: UInt64;
{$IFDEF DEBUG}
  Tid: Cardinal;
{$ENDIF}
  LResult: TTaskResult;
  Kind: Integer;
  LQuotaEntered: Boolean;
  LReservedKind: Integer;
  LKey: UIntPtr;
  LKeyLock: TKeyLock;
begin
{$IFDEF DEBUG}
  Tid := TThread.CurrentThread.ThreadID;
{$ENDIF}
{$IFDEF MSWINDOWS}
  WaitHandles[0] := FExitEvent.Handle;
  WaitHandles[1] := FOwner.FTaskAvailableEvent.Handle;
{$ENDIF}

  SetState(wsBusy);

  while not Terminated do begin
    if FOwner.FStopping then
      Break;

    Task := nil;
    LQuotaEntered := False;
    LReservedKind := -1;

    { STEP 1: Runnable task }
    if Self.FKind = wkBurst then begin
      Task := FOwner.DequeueRunnableTaskMinPriority(5);
      if Task = nil then begin
        Break; // burst worker intentionally exits
      end;
    end
    else if Self.FKind = wkQuota then
      Task := FOwner.DequeueRunnableTaskMinPriority(5)
    else
      Task := FOwner.DequeueRunnableTask;

    if (Self.FKind = wkDynamic) and (Task <> nil) and FOwner.HasKindQuota(Task.Kind) then begin
      FOwner.EnqueueQuotaTask(Task);
      Task := nil;
    end;

    { STEP 2: Quota task }
    if Task = nil then begin
      if Self.FKind = wkQuota then
        Task := FOwner.TryTakeQuotaTaskByKind(FTaskKind, LReservedKind)
      else if (Self.FKind = wkBase) or (Self.FKind = wkDynamic) then
        Task := FOwner.TryTakeQuotaTaskAny(LReservedKind);
      if Task <> nil then begin
        LQuotaEntered := LReservedKind >= 0;

        if Self.FKind = wkBase then begin
          Self.FKind := wkQuota;
          Self.FTaskKind := Task.Kind;
          Inc(FOwner.FQuotaCount);
          Dec(FOwner.FBaseCount);
        end;
      end
      else begin
        if (Self.FKind = wkQuota) then begin
          Task := FOwner.TryTakeQuotaTaskAny(LReservedKind);

          if Task <> nil then begin
            LQuotaEntered := LReservedKind >= 0;
            Self.FTaskKind := Task.Kind;
          end
          else begin
            Task := FOwner.DequeueRunnableTask;
          end;
        end;
      end;
    end;

    { STEP 3: Wait via WaitForMultipleObjects }
    if Task = nil then begin
      SetState(wsIdle);

      if FOwner.FStopping or Terminated then
        Break;

      // 1. 在真正休眠前，先用绝对时间检查一次自己是不是早就该退休了
      // 这样即便被假唤醒，只要没领到活且时间超了，也会立即退役，不会重新睡下！
      var LNowTick := TThread.GetTickCount64;
      var LLastTick := FLastActiveTick;
      if (FOwner.FWorkersTotal > FOwner.FMinWorkers)
          and (LNowTick >= LLastTick)
          and (LNowTick - LLastTick >= FOwner.FIdleTimeoutMs) then
      begin
        if FOwner.RetireSelf(Self) then
          Break;
      end;

      //      // 索引 0 (FExitEvent) 优先级高于 索引 1 (FTaskAvailableEvent)
      //      WaitRes := WaitForMultipleObjects(2, @WaitHandles[0], False, INFINITE);
      // 关键改动：不再无限死等，而是最多等待 FIdleTimeoutMs (例如 1500ms)
{$IFDEF MSWINDOWS}
      WaitRes := WaitForMultipleObjects(2, @WaitHandles[0], False, FOwner.FIdleTimeoutMs);

      case WaitRes of
        WAIT_OBJECT_0: // 定向退出事件触发
          Break;

        WAIT_OBJECT_0 + 1: // 任务通知触发（Auto-Reset 此时已自动复位）
        begin
          if FOwner.FStopping or Terminated then
            Break;
          //          SetState(wsBusy);
          // 醒来后继续循环尝试领任务；如果领不到，下一次进入 STEP 3 时
          // 上面的绝对时间检查就会直接判定超期自退役！
          Continue;
        end;

        WAIT_TIMEOUT: // 超时自检退出！
        begin
          // 如果当前总数大于设定的 MinWorkers，说明自己属于冗余 Worker，直接自毁退出
          if (FOwner.FWorkersTotal > FOwner.FMinWorkers) and (not FOwner.FStopping) then begin
            // 从池管理列表中将自己安全解绑
            if FOwner.RetireSelf(Self) then
              Break;
          end;
          Continue;
        end;
      else
        // 遇到句柄失效或其他系统级异常直接跳出
        Break;
      end;
{$ELSE}
      LWaitStart := TThread.GetTickCount64;
      while True do
      begin
        if (FExitEvent.WaitFor(0) = wrSignaled) or FOwner.FStopping or Terminated then
          Break;
        if TThread.GetTickCount64 - LWaitStart >= FOwner.FIdleTimeoutMs then
        begin
          if (FOwner.FWorkersTotal > FOwner.FMinWorkers) and (not FOwner.FStopping) then
            if FOwner.RetireSelf(Self) then
              Terminate;
          Break;
        end;
        LWaitSlice := 50;
        LWaitResult := FOwner.FTaskAvailableEvent.WaitFor(LWaitSlice);
        if LWaitResult = wrSignaled then
          Break
        else if LWaitResult <> wrTimeout then
        begin
          Terminate;
          Break;
        end;
      end;
      if (FExitEvent.WaitFor(0) = wrSignaled) or FOwner.FStopping or Terminated then
        Break;
      Continue;
{$ENDIF}
    end;

    // 真正领到活了，标记为 Busy，并更新活跃时间
    SetState(wsBusy);
    FLastActiveTick := TThread.GetTickCount64;

    { STEP 4: Cancelled }
    if Task.IsCancelled then begin
      if LQuotaEntered then begin
        FOwner.LeaveKind(Task.Kind);
      end;
      FOwner.DoTaskFinished(Task, TTaskResult.trCanceled, 0, 0);
      Continue;
    end;

    Kind := Task.Kind;

    { STEP 5: Deadline }
    if (Task.DeadlineTick > 0) and (TThread.GetTickCount64 > Task.DeadlineTick) then begin
      Task.Cancel;
      if LQuotaEntered then begin
        FOwner.LeaveKind(Kind);
      end;
      FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].Expired);
      FOwner.DoTaskFinished(Task, TTaskResult.trCanceled, 0, 0);
      Continue;
    end;

    { STEP 6: Quota }
    if (Self.FKind = wkQuota) or FOwner.HasKindQuota(Kind) then begin
      if (not LQuotaEntered) and (not FOwner.TryEnterKind(Kind)) then begin
        FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].QuotaDenied);
        FOwner.EnqueueQuotaTask(Task);

        if Self.FKind = wkQuota then begin
          Self.FKind := wkBase;
          Self.FTaskKind := -1;
          Dec(FOwner.FQuotaCount);
          Inc(FOwner.FBaseCount);
        end;

        Continue;
      end;

      LQuotaEntered := True;

      if Self.FKind = wkBase then begin
        Self.FKind := wkQuota;
        Self.FTaskKind := Kind;
        Inc(FOwner.FQuotaCount);
        Dec(FOwner.FBaseCount);
      end;
    end;

    { STEP 7: Execute }

    LKey := Task.Key;
    LKeyLock := FOwner.EnterKey(LKey);
    try
      LRetry := 0;
      StartTick := TThread.GetTickCount64;
      FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].Started);

      while True do begin
        try
          Task.Run;
        except
          on E: Exception do begin
            LResult := TTaskResult.trFailed;
            FOwner.DoTaskExcept(Task);
            break;
          end;
        end;

        if Task.TaskDone then begin
          if Task.IsCancelled then
            LResult := TTaskResult.trCanceled
          else
            LResult := TTaskResult.trSucceeded;
          Break;
        end;

        if not Task.CanRetry or (LRetry >= FOwner.FMaxRetry) then begin
          FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].Failed);
          LResult := TTaskResult.trFailed;
          Break;
        end;

        Inc(LRetry);
        FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].Retried);
        Sleep(BackoffMs(LRetry));
      end;

      var LEndTick := TThread.GetTickCount64;
      if LEndTick >= StartTick then
        Latency := (LEndTick - StartTick) * 1000
      else
        Latency := 0;
      FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].ExecTimeUsTotal, Latency);
      FOwner.IncMetric(Kind, FOwner.FMetrics[Kind].Completed);

      FOwner.DoTaskFinished(Task, LResult, LRetry, Latency);

    finally
      try
        FOwner.LeaveKey(LKeyLock, LKey);
      finally
        Task.Cleanup;
      end;

      if LQuotaEntered then begin
        FOwner.LeaveKind(Kind);
      end;

      if Self.FKind = wkQuota then begin
        if FOwner.FWorkersIdle <= 0 then begin
          Self.FKind := wkBase;
          Self.FTaskKind := -1;
          Dec(FOwner.FQuotaCount);
          Inc(FOwner.FBaseCount);
        end;
      end;
      FLastActiveTick := TThread.GetTickCount64;
      Self.FOwner.CheckScale;
    end;
  end;

  SetState(wsStopping);

  if Self.FKind = wkBurst then
    FOwner.OnBurstWorkerExit(Self);
end;

procedure TCommonThreadPool.AddMetrics(var Dst: TThreadPoolMetrics; const Src: TThreadPoolMetrics);
begin
  Inc(Dst.Enqueued, Src.Enqueued);
  Inc(Dst.Started, Src.Started);
  Inc(Dst.Completed, Src.Completed);
  Inc(Dst.Failed, Src.Failed);
  Inc(Dst.Retried, Src.Retried);
  Inc(Dst.Canceled, Src.Canceled);
  Inc(Dst.Throttled, Src.Throttled);
  Inc(Dst.QuotaDenied, Src.QuotaDenied);
  Inc(Dst.Expired, Src.Expired);
  Inc(Dst.QueueDepth, Src.QueueDepth);
  Inc(Dst.ExecTimeUsTotal, Src.ExecTimeUsTotal);
end;

function TCommonThreadPool.AllowByRate(Kind: Integer): Boolean;
var
  L: TKindRateLimiter;
  Now: UInt64;
begin
  if FStopping then
    Exit(False);
  if FAcceptingStopped then
    Exit(False);

  Result := True;
  TLockDiagnostics.CriticalSectionEnter(FRateCS, 'TCommonThreadPool.Rate');
  try
    if not FRateLimiters.TryGetValue(Kind, L) then
      Exit;

    if (L.Capacity <= 0) or (L.RefillPerSec <= 0) then
      Exit;

    Now := TThread.GetTickCount64;
    if Now > L.LastTick then
      Inc(L.Tokens, ((Now - L.LastTick) * L.RefillPerSec) div 1000);
    if L.Tokens > L.Capacity then
      L.Tokens := L.Capacity;

    if Now > L.LastTick then
      L.LastTick := Now;

    if L.Tokens <= 0 then
      Result := False
    else
      Dec(L.Tokens);

    FRateLimiters[Kind] := L;
  finally
    TLockDiagnostics.CriticalSectionExit(FRateCS, 'TCommonThreadPool.Rate');
  end;
end;

function TCommonThreadPool.AvgExecTimeUs(const M: TThreadPoolMetrics): Double;
begin
  if M.Completed = 0 then
    Result := 0
  else
    Result := M.ExecTimeUsTotal / M.Completed;
end;

procedure TCommonThreadPool.CancelByKey(Key: UIntPtr);
var
  P: Integer;
  Task: IThreadTask;
  TempQueue: TQueue<IThreadTask>;
begin
  if Key = 0 then
    Exit;

  for P := 0 to PRIORITY_MAX do begin
    TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue');
    try
      TempQueue := TQueue<IThreadTask>.Create;
      try
        while FQueues[P].Count > 0 do begin
          Task := FQueues[P].Dequeue;
          if Task.Key = Key then
            Task.Cancel
          else
            TempQueue.Enqueue(Task);
        end;

        FQueues[P].Free;
        FQueues[P] := TempQueue;
        TempQueue := nil;
      finally
        TempQueue.Free;
      end;
    finally
      TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
    end;
  end;
end;

class procedure TCommonThreadPool.CancelByOwner(Owner: UIntPtr);
var
  LPool: TCommonThreadPool;
begin
  LPool := GetInstance;
  if LPool <> nil then
    LPool._CancelByOwner(Owner);
end;

procedure TCommonThreadPool.CheckScale;
begin
  UpdateCpuUsage;
  // Scale UP
  if (((FQueueDepth - FQueueQuota) > (FBaseCount + FDynamicCount) * 2)
      or ((FQueueQuota > 0) and (FWorkersIdle = 0) and HasEligibleQuotaTask))
      and (FWorkersTotal < FMaxWorkers)
      and CpuAllowsScaleUp(CPU_BASE_LIMIT) then
    SpawnWorker;

  // Scale DOWN
  if (FWorkersIdle > 0) and (FWorkersTotal > FMinWorkers) then
    RetireIdleWorker;
end;

function TCommonThreadPool.CpuAllowsScaleUp(Limit: Integer): Boolean;
begin
  Result := (not FUseCpuUsage) or (FCachedCpu < Limit);
end;

{ ================= Thread Pool ================= }

constructor TCommonThreadPool.Create(WorkerCount: Integer);
var
  I, P: Integer;
  CPU: Integer;
begin
  FStopping := false;
  FStopped := false;
  FAcceptingStopped := false;
  FTaskKinds := TDictionary<Integer, TTaskKindConfig>.Create;

  // ManualReset = False (自动重置，唤醒一个 Worker 后系统内核原子清除信号)
  // InitialState = False
  FTaskAvailableEvent := TEvent.Create(nil, False, False, '');

  FDropTaskOnThrottle := False;

  FQuotaQueues := TDictionary<Integer, TQueue<IThreadTask>>.Create;
  FQuotaQueueCS := TDictionary<Integer, TCriticalSection>.Create;

  for P := 0 to PRIORITY_MAX do begin
    FQueues[P] := TQueue<IThreadTask>.Create;
    FQueueLocks[P] := TCriticalSection.Create;
  end;

  FKeyLocks := TObjectDictionary<UIntPtr, TKeyLock>.Create([doOwnsValues]);
  FKeyLockCS := TCriticalSection.Create;
  FWorkerCS := TCriticalSection.Create;

  FMetrics := TDictionary<Integer, PThreadPoolMetrics>.Create;
  FMetricsCS := TCriticalSection.Create;

  FRateLimiters := TDictionary<Integer, TKindRateLimiter>.Create;
  FRateCS := TCriticalSection.Create;

  FActiveByKind := TDictionary<Integer, Integer>.Create;
  FQuotaByKind := TDictionary<Integer, Integer>.Create;
  FQuotaCS := TCriticalSection.Create;

  FUseCpuUsage := false;

  CPU := System.CPUCount;
  if CPU < 1 then
    CPU := 1;
  FMinWorkers := EnsureRange(CPU div 4, 2, 4);
  FMaxWorkers := EnsureRange(CPU, 4, 16);

  FBurstLimit := Max(2, CPU div 2);
  FIdleTimeoutMs := 60_000;
  FMaxRetry := 2;

  WorkerCount := EnsureRange(WorkerCount, FMinWorkers, FMaxWorkers);

  SetLength(FWorkers, WorkerCount);
  FWorkersIdle := Length(FWorkers);
  FWorkersTotal := 0;
  FBaseCount := 0;
  for I := 0 to WorkerCount - 1 do begin
    Inc(FWorkersTotal);
    Inc(FBaseCount);
    FWorkers[I] := TWorker.Create(Self);
    FWorkers[I].FreeOnTerminate := false;
    FWorkers[I].Start;
  end;
end;

function TCommonThreadPool.DequeueRunnableTask: IThreadTask;
var
  P: Integer;
begin
  Result := nil;

  for P := PRIORITY_MAX downto 0 do begin
    TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue DequeueRunnableTask');
    try
      if FQueues[P].Count > 0 then begin
        Result := FQueues[P].Dequeue;
        Dec(FQueueDepth);
        Exit;
      end;
    finally
      TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
    end;
  end;
end;

function TCommonThreadPool.DequeueRunnableTaskMinPriority(MinPriority: Integer): IThreadTask;
var
  P, Kind: Integer;
begin
  Result := nil;

  for P := PRIORITY_MAX downto MinPriority do begin
    TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue');
    try
      if FQueues[P].Count > 0 then begin
        Result := FQueues[P].Dequeue;
        Dec(FQueueDepth);
        Kind := GetKind(Result);
        IncMetric(Kind, FMetrics[Kind].QueueDepth, -1);
        Exit;
      end;
    finally
      TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
    end;
  end;
end;

// ---------------------------- TAnonymousThreadTask ----------------------------

constructor TAnonymousThreadTask.Create(
    const AFunc: TFunc<Boolean>;
    APriority: Byte;
    AKind: Integer;
    AOwner, AKey: UIntPtr;
    ADeadlineTick: UInt64;
    ACanRetry: Boolean;
    AContext: TObject;
    const AContextLease: IInterface
);
begin
  inherited Create;
  FFunc := AFunc;
  FPriority := APriority;
  FKind := AKind;
  FOwner := AOwner;
  FKey := AKey;
  FDeadlineTick := ADeadlineTick;
  FCanRetry := ACanRetry;
  FDone := False;
  FContext := AContext;
  FContextLease := AContextLease;
end;

function TAnonymousThreadTask.Key: UIntPtr;
begin
  Result := FKey;
end;

function TAnonymousThreadTask.Owner: UIntPtr;
begin
  Result := FOwner;
end;

function TAnonymousThreadTask.Priority: Byte;
begin
  Result := FPriority;
end;

function TAnonymousThreadTask.DeadlineTick: UInt64;
begin
  Result := FDeadlineTick;
end;

destructor TAnonymousThreadTask.Destroy;
begin
  FContext := nil;
  inherited;
end;

procedure TAnonymousThreadTask.Run;
begin
  if FCanceled then begin
    FSuccess := False;
    Exit;
  end;

  try
    FSuccess := FFunc();
  except
    on E: Exception do begin
      FSuccess := False;
      raise;
    end;
  end;
end;

function TAnonymousThreadTask.TaskDone: Boolean;
begin
  Result := FSuccess or FCanceled;
end;

function TAnonymousThreadTask.CanRetry: Boolean;
begin
  Result := FCanRetry and (not FSuccess) and (not FCanceled);
end;

procedure TAnonymousThreadTask.Cancel;
begin
  FCanceled := True;
end;

function TAnonymousThreadTask.IsCancelled: Boolean;
begin
  Result := FCanceled;
end;

procedure TAnonymousThreadTask.Cleanup;
begin
  FFunc := nil;
end;

function TAnonymousThreadTask.Context: TObject;
begin
  Result := FContext;
end;

function TAnonymousThreadTask.Kind: Integer;
begin
  Result := FKind;
end;

// ---------------------------- Initialization ----------------------------
destructor TCommonThreadPool.Destroy;
var
  W: TWorker;
  I: Integer;
  P: PThreadPoolMetrics;
  Q: TQueue<IThreadTask>;
  LCs: TPair<Integer, TCriticalSection>;
  LKeys: TArray<Integer>;
begin
  _Stop(True);

  for W in FWorkers do
    W.Free;
  SetLength(FWorkers, 0);

  if Length(FBurstWorkers) > 0 then begin
    for W in FBurstWorkers do
      W.Free;
    SetLength(FBurstWorkers, 0);
  end;

  for I := 0 to PRIORITY_MAX do begin
    FQueues[I].Free;
    FQueueLocks[I].Free;
  end;

  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    for Q in FQuotaQueues.Values do
      Q.Free;
    FQuotaQueues.Free;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;

  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    for P in FMetrics.Values do
      Dispose(P);
    FMetrics.Free;
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;
  FMetricsCS.Free;

  if FCPU <> nil then
    FCPU.Free;

  FRateLimiters.Free;
  FRateCS.Free;

  FActiveByKind.Free;
  FQuotaByKind.Free;
  FQuotaCS.Free;

  FTaskAvailableEvent.Free;
  FTaskKinds.Free;
  FKeyLocks.Free;
  FKeyLockCS.Free;
  FWorkerCS.Free;
  if FQuotaQueueCS.Count > 0 then begin
    LKeys := FQuotaQueueCS.Keys.ToArray;

    for I := Low(LKeys) to High(LKeys) do begin
      LCs := FQuotaQueueCS.ExtractPair(LKeys[I]);
      LCs.Value.Free;
    end;
  end;
  FQuotaQueueCS.Free;
end;

procedure TCommonThreadPool.DoTaskExcept(const ATask: IThreadTask);
var
  LTask: IThreadTask;
begin
  if FStopping then
    Exit;

  if Assigned(FOnTaskExcept) then begin
    LTask := ATask;

    TThread.Queue(
        nil,
        procedure
        begin
          if FStopping then
            Exit;
          FOnTaskExcept(Self, LTask);
        end
    );
  end;
end;

procedure TCommonThreadPool.DoTaskFinished(
    const ATask: IThreadTask;
    const AResult: TTaskResult;
    const ARetryCount: Integer;
    const AExecTimeUs: UInt64
);
var
  LTask: IThreadTask;
begin
  if FStopping then
    Exit;

  // 去掉 TThread.Queue，直接在工作线程执行用户回调（用户回调内使用 TInterlocked 保证线程安全）
  if Assigned(FOnTaskFinished) then
    FOnTaskFinished(ATask, AResult, ARetryCount, AExecTimeUs);
end;

function TCommonThreadPool.DumpThreadPoolStats: string;
var
  Kind: Integer;
  Cfg: TTaskKindConfig;
  M: PThreadPoolMetrics;
begin
  Result := '';
  for Kind in FTaskKinds.Keys do begin
    Cfg := FTaskKinds[Kind];
    if FMetrics.TryGetValue(Kind, M) then begin
      if Result = '' then
        Result :=
            Format('[%s] Q:%d Run:%d Done:%d Fail:%d', [Cfg.Name, M^.QueueDepth, M^.Started, M^.Completed, M^.Failed])
      else
        Result :=
            Result
                + sLineBreak
                + Format(
                    '[%s] Q:%d Run:%d Done:%d Fail:%d',
                    [Cfg.Name, M^.QueueDepth, M^.Started, M^.Completed, M^.Failed]);
    end;
  end;
end;

procedure TCommonThreadPool.WakeupIdleWorkerIfNeeded;
begin
  // 消除空转积压：仅当池内确实有 Worker 正在休眠阻塞时才发出单次唤醒
  // 忙碌中的 Worker 自带循环取任务机制，无需被提前喂入无意义的事件信号
  if (FWorkersIdle > 0) and (not FStopping) and (not FAcceptingStopped) then
    FTaskAvailableEvent.SetEvent;
end;

procedure TCommonThreadPool.Enqueue(const Task: IThreadTask; const IsRequeue: Boolean = False);
var
  P, Kind: Integer;
  TaskKey: UIntPtr;
  PriorityValue: Byte;
  Metrics: PThreadPoolMetrics;
begin
  if FAcceptingStopped or FStopping or FStopped then
    Exit;

  if Task = nil then
    Exit;

  Kind := GetKind(Task);
  TaskKey := Task.Key;
  PriorityValue := Task.Priority;

  if not IsKindRegistered(Kind) then begin
{$IFDEF DEBUG}
    Log(
        Format(
            'ThreadPool.Enqueue rejected: Kind not registered (Kind=%d Key=%x Priority=%d)',
            [Kind, TaskKey, PriorityValue]
        ),
        etError
    );
{$ENDIF}
    raise Exception.CreateFmt('Task kind %d is not registered', [Kind]);
  end;

  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    if not FMetrics.TryGetValue(Kind, Metrics) then begin
      New(Metrics);
      FillChar(Metrics^, SizeOf(TThreadPoolMetrics), 0);
      FMetrics.Add(Kind, Metrics);
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;

  if not AllowByRate(Kind) then begin
    IncMetric(Kind, FMetrics[Kind].Throttled);

    if FDropTaskOnThrottle then begin
      IncMetric(Kind, FMetrics[Kind].Dropped);
{$IFDEF DEBUG}
      Log(Format('TASK DROPPED due to throttle (Kind=%d Key=%x)', [Kind, TaskKey]), etWarning);
{$ENDIF}
      Exit;
    end;
  end;

  if PriorityValue > PRIORITY_MAX then
    P := PRIORITY_MAX
  else
    P := PriorityValue;

  TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue Enqueue');
  try
    FQueues[P].Enqueue(Task);
    Inc(FQueueDepth); // <-- 关键修复：必须递增全局待运行队列深度！

    if not IsRequeue then begin
      IncMetric(Kind, FMetrics[Kind].Enqueued);
      IncMetric(Kind, FMetrics[Kind].QueueDepth);
    end
    else begin
      IncMetric(Kind, FMetrics[Kind].Requeued);
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
  end;

  if not IsRequeue then begin
    try
      if (PriorityValue >= 5) and (FWorkersIdle = 0) and (FWorkersTotal < FMaxWorkers + FBurstLimit) then begin
        SpawnBurstWorker;
      end
      else begin
        CheckScale;
      end;
    except
      on E: Exception do
        Log('TCommonThreadPool.Enqueue %s' + sLineBreak + '%s', [E.Message, E.StackTrace], etException);
    end;
  end;

  // 按需唤醒空闲 Worker
  WakeupIdleWorkerIfNeeded;
end;

procedure TCommonThreadPool.EnqueueFunc(
    const AFunc: TFunc<Boolean>;
    APriority: Byte;
    AKind: Integer;
    ATaskOwner, AKey: UIntPtr;
    ADeadlineTick: UInt64;
    ACanRetry: Boolean;
    AContext: TObject;
    const AContextLease: IInterface
);
var
  LConfig: TTaskKindConfig;
  LEffectivePriority: Byte;
begin
  LEffectivePriority := APriority;
  if (APriority = 0) and GetKindConfig(AKind, LConfig) then
    LEffectivePriority := LConfig.DefaultPriority;

  if LEffectivePriority > PRIORITY_MAX then
    LEffectivePriority := PRIORITY_MAX;

  // 直接提交给当前实例 Self，坚决不走 GetInstance 单例
  Self.Enqueue(
      TAnonymousThreadTask
          .Create(AFunc, LEffectivePriority, AKind, ATaskOwner, AKey, ADeadlineTick, ACanRetry, AContext, AContextLease)
  );
end;

class procedure TCommonThreadPool.EnqueueProc(
    const AFunc: TFunc<Boolean>;
    APriority: Byte = 0;
    AKind: Integer = 0;
    ATaskOwner: UIntPtr = 0;
    AKey: UIntPtr = 0;
    ADeadlineTick: UInt64 = 0;
    ACanRetry: Boolean = False;
    AContext: TObject = nil;
    const AContextLease: IInterface = nil
);
var
  LPool: TCommonThreadPool;
  LConfig: TTaskKindConfig;
  LEffectivePriority: Byte;
begin
  LEffectivePriority := APriority;
  if (APriority = 0) then begin
    LPool := GetInstance;
    if (LPool <> nil) and LPool.GetKindConfig(AKind, LConfig) then
      LEffectivePriority := LConfig.DefaultPriority;
  end;

  if LEffectivePriority > PRIORITY_MAX then
    LEffectivePriority := PRIORITY_MAX;

  EnqueueTask(
      TAnonymousThreadTask
          .Create(AFunc, LEffectivePriority, AKind, ATaskOwner, AKey, ADeadlineTick, ACanRetry, AContext, AContextLease)
  );
end;

procedure TCommonThreadPool.EnqueueQuotaTask(const Task: IThreadTask);
var
  Q: TQueue<IThreadTask>;
  Kind: Integer;
begin
  if Task = nil then
    Exit;

  Kind := GetKind(Task);

  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    if not FQuotaQueues.TryGetValue(Kind, Q) then begin
      Q := TQueue<IThreadTask>.Create;
      FQuotaQueues.Add(Kind, Q);
    end;
    Q.Enqueue(Task);
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;

  WakeupIdleWorkerIfNeeded;
end;

procedure TCommonThreadPool.EnqueueRunnableTask(const Task: IThreadTask);
var
  P: Integer;
begin
  if Task = nil then
    Exit;

  P := Task.Priority;
  if (P < 0) or (P > PRIORITY_MAX) then
    P := 0;

  TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue');
  try
    FQueues[P].Enqueue(Task);
    Inc(FQueueDepth);
  finally
    TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
  end;

  WakeupIdleWorkerIfNeeded;
end;

class procedure TCommonThreadPool.EnqueueTask(const Task: IThreadTask);
var
  LPool: TCommonThreadPool;
begin
  LPool := GetInstance;
  if LPool <> nil then
    LPool.Enqueue(Task);
end;

function TCommonThreadPool.EnterKey(Key: UIntPtr): TKeyLock;
begin
  if Key = 0 then
    Exit(nil);

  TLockDiagnostics.CriticalSectionEnter(FKeyLockCS, 'TCommonThreadPool.Key');
  try
    if not FKeyLocks.TryGetValue(Key, Result) then begin
      Result := TKeyLock.Create;
      try
        FKeyLocks.Add(Key, Result);
      except
        Result.Free;
        raise;
      end;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FKeyLockCS, 'TCommonThreadPool.Key');
  end;
  TLockDiagnostics.LightweightBeginWrite(Result.Lock, 'TCommonThreadPool.Key', Pointer(Key));
end;

class function TCommonThreadPool.GetInstance: TCommonThreadPool;
begin
  if TInterlocked.CompareExchange(FGlobalStopping, 0, 0) <> 0 then begin
    Result := nil;
    Exit;
  end;

  if not Assigned(TCommonThreadPool.FInstance) then
    TCommonThreadPool.FInstance := TCommonThreadPool.Create(4);

  Result := FInstance;
end;

function TCommonThreadPool.GetKind(const Task: IThreadTask): Integer;
begin
  Result := Task.Kind;
end;

function TCommonThreadPool.GetKindConfig(const AKind: Integer; out KindCfg: TTaskKindConfig): Boolean;
begin
  Result := Assigned(FTaskKinds) and FTaskKinds.TryGetValue(AKind, KindCfg);
end;

function TCommonThreadPool.GetMetrics: TThreadPoolMetrics;
begin
  // 搬移原先 GetMetricsSummary 的汇总逻辑，但操作的是当前实例的 FMetricsCS、FQueues 与 FQuotaCS
  Result := Self.GetMetricsSummaryInternal;
end;

function TCommonThreadPool.GetMetricsByKind: TDictionary<Integer, TThreadPoolMetrics>;
var
  K: Integer;
  P: PThreadPoolMetrics;
begin
  Result := TDictionary<Integer, TThreadPoolMetrics>.Create;

  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    for K in FMetrics.Keys do begin
      P := FMetrics[K];
      Result.Add(K, P^);
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;
end;

function TCommonThreadPool.GetMetricsForKind(Kind: Integer; out Metrics: TThreadPoolMetrics): Boolean;
var
  P: PThreadPoolMetrics;
begin
  Result := False;
  FillChar(Metrics, SizeOf(Metrics), 0);

  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    if FMetrics.TryGetValue(Kind, P) then begin
      Metrics := P^;
      Result := True;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;
end;

class function TCommonThreadPool.GetMetricsSummary: TThreadPoolMetrics;
var
  LPool: TCommonThreadPool;
begin
  FillChar(Result, SizeOf(Result), 0);
  LPool := GetInstance;
  if LPool <> nil then
    Result := LPool.GetMetricsSummaryInternal;
end;

function TCommonThreadPool.GetMetricsSummaryInternal: TThreadPoolMetrics;
var
  P: PThreadPoolMetrics;
  I: Integer;
  Pair: TPair<Integer, TQueue<IThreadTask>>;
begin
  FillChar(Result, SizeOf(Result), 0);

  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    for P in FMetrics.Values do
      AddMetrics(Result, P^);
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;

  Result.RunnableQueue := 0;
  Result.QueueDepth := 0;

  for I := Low(FQueues) to High(FQueues) do begin
    Inc(Result.RunnableQueue, FQueues[I].Count);
    Inc(Result.QueueDepth, FQueues[I].Count);
  end;

  Result.QuotaQueue := 0;

  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    for Pair in FQuotaQueues do begin
      Inc(Result.QuotaQueue, Pair.Value.Count);
      Inc(Result.QueueDepth, Pair.Value.Count);
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

// 实例方法：直接返回当前 Self 对象的真实统计
function TCommonThreadPool.GetStats: TThreadPoolWorkerStats;
begin
  Result := Self._GetWorkerStats;
end;

class function TCommonThreadPool.GetTaskKindConfig(AKind: Integer; out Cfg: TTaskKindConfig): Boolean;
var
  LPool: TCommonThreadPool;
begin
  LPool := GetInstance;
  Result := (LPool <> nil) and LPool.GetKindConfig(AKind, Cfg);
end;

class function TCommonThreadPool.GetTaskKindName(AKind: Integer): string;
var
  Cfg: TTaskKindConfig;
begin
  if GetTaskKindConfig(AKind, Cfg) then
    Result := Cfg.Name
  else
    Result := Format('Kind(%d)', [AKind]);
end;

class function TCommonThreadPool.GetWorkerStats: TThreadPoolWorkerStats;
var
  LPool: TCommonThreadPool;
begin
  FillChar(Result, SizeOf(Result), 0);
  LPool := GetInstance;
  if LPool <> nil then
    Result := LPool._GetWorkerStats;
end;

function TCommonThreadPool.HasKindQuota(Kind: Integer): Boolean;
begin
  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    Result := FQuotaByKind.ContainsKey(Kind);
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

procedure TCommonThreadPool.IncMetric(Kind: Integer; var Field: Int64; Delta: Int64);
begin
  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    if not FMetrics.ContainsKey(Kind) then
      FMetrics.Add(Kind, New(PThreadPoolMetrics));
    Inc(Field, Delta);
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;
end;

function TCommonThreadPool.IsKindRegistered(AKind: Integer): Boolean;
begin
  Result := FTaskKinds.ContainsKey(AKind);
end;

procedure TCommonThreadPool.LeaveKey(const ALock: TKeyLock; Key: UIntPtr);
begin
  if (ALock = nil) or (Key = 0) then
    Exit;

  TLockDiagnostics.LightweightEndWrite(ALock.Lock, 'TCommonThreadPool.Key', Pointer(Key));
end;

procedure TCommonThreadPool.LeaveKind(Kind: Integer);
var
  V: Integer;
  Q: TQueue<IThreadTask>;
  LShouldWake: Boolean;
begin
  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    if not FActiveByKind.TryGetValue(Kind, V) then
      Exit;

    Dec(V);
    if V < 0 then
      V := 0;

    FActiveByKind[Kind] := V;
    LShouldWake := FQuotaQueues.TryGetValue(Kind, Q) and (Q.Count > 0);
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;

  if LShouldWake then
    WakeupIdleWorkerIfNeeded;
end;

function TCommonThreadPool.MetricsSnapshot: TDictionary<Integer, PThreadPoolMetrics>;
begin
  TLockDiagnostics.CriticalSectionEnter(FMetricsCS, 'TCommonThreadPool.Metrics');
  try
    Result := TDictionary<Integer, PThreadPoolMetrics>.Create(FMetrics);
  finally
    TLockDiagnostics.CriticalSectionExit(FMetricsCS, 'TCommonThreadPool.Metrics');
  end;
end;

procedure TCommonThreadPool.OnBurstWorkerExit(Worker: TWorker);
var
  I, N: Integer;
begin
  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    for I := 0 to High(FBurstWorkers) do begin
      if FBurstWorkers[I] = Worker then begin
        for N := I to High(FBurstWorkers) - 1 do
          FBurstWorkers[N] := FBurstWorkers[N + 1];

        SetLength(FBurstWorkers, Length(FBurstWorkers) - 1);
        Break;
      end;
    end;

    Dec(FWorkersTotal);
    Dec(FWorkersBurst);
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

procedure TCommonThreadPool.RegisterKind(
    AKind: Integer;
    const AName: string;
    MaxWorkers: Integer;
    RateCapacity, RateRefillPerSec: Int64;
    DefaultPriority: Byte
);
begin
  Self._RegisterTaskKind(AKind, AName, MaxWorkers, RateCapacity, RateRefillPerSec, DefaultPriority);
end;

class procedure TCommonThreadPool.RegisterTaskKind(
    AKind: Integer;
    const AName: string;
    MaxWorkers: Integer;
    RateCapacity, RateRefillPerSec: Int64;
    DefaultPriority: Byte
);
var
  LPool: TCommonThreadPool;
begin
  LPool := GetInstance;
  if LPool <> nil then
    LPool._RegisterTaskKind(AKind, AName, MaxWorkers, RateCapacity, RateRefillPerSec, DefaultPriority);
end;

procedure TCommonThreadPool.RetireIdleWorker;
var
  I, J: Integer;
  Worker: TWorker;
  WorkerToRetire: TWorker;
  NowTick, LLastTick: UInt64;
  Len: Integer;
begin
  WorkerToRetire := nil;

  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    if FWorkersTotal <= FMinWorkers then
      Exit;

    NowTick := TThread.GetTickCount64;
    Len := Length(FWorkers);

    for I := Len - 1 downto 0 do begin
      Worker := FWorkers[I];
      LLastTick := Worker.LastActiveTick;

      if (Worker.ThreadID <> TThread.CurrentThread.ThreadID)
          and (Worker.State = wsIdle)
          and (NowTick >= LLastTick)
          and (NowTick - LLastTick >= FIdleTimeoutMs)
          and ((Worker.FKind = wkDynamic) or (FBaseCount + FQuotaCount > FMinWorkers)) then
      begin
        WorkerToRetire := Worker;
        WorkerToRetire.SetState(wsStopping);

        Dec(FWorkersTotal);
        case Worker.FKind of
          wkBase: Dec(FBaseCount);
          wkDynamic: Dec(FDynamicCount);
          wkQuota: Dec(FQuotaCount);
          wkBurst: Dec(FWorkersBurst);
        end;

        for J := I to Len - 2 do
          FWorkers[J] := FWorkers[J + 1];

        SetLength(FWorkers, Len - 1);
        Break;
      end;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;

  if WorkerToRetire <> nil then begin
    // 定向通知退役 Worker，彻底避免信号截胡和 WaitFor 死锁
    WorkerToRetire.SignalExit;
    WorkerToRetire.WaitFor;
    WorkerToRetire.Free;
  end;
end;

function TCommonThreadPool.RetireSelf(AWorker: TWorker): Boolean;
var
  I, Len: Integer;
begin
  Result := False;
  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    if FWorkersTotal <= FMinWorkers then
      Exit;
    if (AWorker.FKind <> wkDynamic) and (FBaseCount + FQuotaCount <= FMinWorkers) then
      Exit;

    Len := Length(FWorkers);
    for I := 0 to Len - 1 do begin
      if FWorkers[I] = AWorker then begin
        // 将后续元素前移并缩减数组长度
        if I < Len - 1 then
          Move(FWorkers[I + 1], FWorkers[I], (Len - 1 - I) * SizeOf(TWorker));
        SetLength(FWorkers, Len - 1);
        Dec(FWorkersTotal);
        case AWorker.FKind of
          wkBase: Dec(FBaseCount);
          wkDynamic: Dec(FDynamicCount);
          wkQuota: Dec(FQuotaCount);
          wkBurst: Dec(FWorkersBurst);
        end;
        Result := True;
        Break;
      end;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;

  if Result then begin
    AWorker.FreeOnTerminate := True;
    AWorker.Terminate;
  end;
end;

procedure TCommonThreadPool.SetKindQuota(Kind: Integer; MaxWorkers: Integer);
var
  Q: TQueue<IThreadTask>;
  CS: TCriticalSection;
  Task: IThreadTask;
begin
  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    if MaxWorkers <= 0 then begin
      FQuotaByKind.Remove(Kind);
      FActiveByKind.Remove(Kind);

      if FQuotaQueues.TryGetValue(Kind, Q) and FQuotaQueueCS.TryGetValue(Kind, CS) then begin
        TLockDiagnostics.CriticalSectionEnter(CS, 'TCommonThreadPool.QuotaQueue');
        try
          while Q.Count > 0 do begin
            Task := Q.Dequeue;
            EnqueueRunnableTask(Task);
          end;
        finally
          TLockDiagnostics.CriticalSectionExit(CS, 'TCommonThreadPool.QuotaQueue');
        end;

        FQuotaQueues.Remove(Kind);
        Q.Free;
      end;

      if FQuotaQueueCS.TryGetValue(Kind, CS) then begin
        FQuotaQueueCS.Remove(Kind);
        CS.Free;
      end;

      Exit;
    end;

    FQuotaByKind.AddOrSetValue(Kind, MaxWorkers);

    if not FActiveByKind.ContainsKey(Kind) then
      FActiveByKind.Add(Kind, 0);

    if not FQuotaQueues.ContainsKey(Kind) then
      FQuotaQueues.Add(Kind, TQueue<IThreadTask>.Create);

    if not FQuotaQueueCS.ContainsKey(Kind) then
      FQuotaQueueCS.Add(Kind, TCriticalSection.Create);

  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

procedure TCommonThreadPool.SetRateLimit(Kind: Integer; Capacity, RefillPerSec: Int64);
var
  L: TKindRateLimiter;
begin
  TLockDiagnostics.CriticalSectionEnter(FRateCS, 'TCommonThreadPool.Rate');
  try
    if (Capacity <= 0) or (RefillPerSec <= 0) then begin
      FRateLimiters.Remove(Kind);
      Exit;
    end;

    L.Capacity := Capacity;
    L.Tokens := Capacity;
    L.RefillPerSec := RefillPerSec;
    L.LastTick := TThread.GetTickCount64;

    FRateLimiters.AddOrSetValue(Kind, L);
  finally
    TLockDiagnostics.CriticalSectionExit(FRateCS, 'TCommonThreadPool.Rate');
  end;
end;

procedure TCommonThreadPool.SetUseCpuUsage(const Value: Boolean);
begin
  FUseCpuUsage := Value;
  if FUseCpuUsage and (FCPU = nil) then
    FCPU := TCPUUsageMonitor.Create;
end;

procedure TCommonThreadPool.SpawnBurstWorker;
var
  W: TWorker;
begin
  UpdateCpuUsage;

  if not CpuAllowsScaleUp(CPU_BURST_LIMIT) then
    Exit;

  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    if FWorkersTotal >= FMaxWorkers + FBurstLimit then
      Exit;

    W := TWorker.Create(Self);
    W.FKind := wkBurst;
    W.FTaskKind := -1;
    W.FState := wsBusy;
    Inc(FWorkersTotal);
    Inc(FWorkersBurst);
    Inc(FWorkersBusy);

    SetLength(FBurstWorkers, Length(FBurstWorkers) + 1);
    FBurstWorkers[High(FBurstWorkers)] := W;
    W.FreeOnTerminate := True;
    W.Start;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

procedure TCommonThreadPool.SpawnWorker;
var
  Worker: TWorker;
begin
  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    if FWorkersTotal >= FMaxWorkers then
      Exit;

    Worker := TWorker.Create(Self);
    Worker.FKind := wkDynamic;
    Inc(FWorkersTotal);
    Inc(FWorkersIdle);
    Inc(FDynamicCount);

    Worker.FreeOnTerminate := False;
    SetLength(FWorkers, Length(FWorkers) + 1);
    FWorkers[High(FWorkers)] := Worker;

    Worker.Start;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

class procedure TCommonThreadPool.Stop(Wait: Boolean);
begin
  TInterlocked.Exchange(FGlobalStopping, 1);
  if Assigned(FInstance) then
    FInstance._Stop(Wait);
end;

class procedure TCommonThreadPool.StopAccepting;
var
  W: TWorker;
begin
  TInterlocked.Exchange(FGlobalStopping, 1);
  if not Assigned(FInstance) then
    Exit;

  FInstance.FAcceptingStopped := True;

  // 唤醒所有正在休眠的 Worker，使它们处理完残留任务后尽快退出
  TLockDiagnostics.CriticalSectionEnter(FInstance.FWorkerCS, 'TCommonThreadPool.Worker');
  try
    for W in FInstance.FWorkers do
      W.SignalExit;
    for W in FInstance.FBurstWorkers do
      W.SignalExit;
  finally
    TLockDiagnostics.CriticalSectionExit(FInstance.FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

class function TCommonThreadPool.IsStopped: Boolean;
begin
  Result := (not Assigned(FInstance)) or FInstance.Stopped;
end;

function TCommonThreadPool.TryEnterKind(Kind: Integer): Boolean;
var
  Active, Quota: Integer;
begin
  if FStopping then
    Exit(false);
  if FAcceptingStopped then
    Exit(false);
  Result := True;
  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    if not FQuotaByKind.TryGetValue(Kind, Quota) then
      Exit;

    Active := FActiveByKind[Kind];
    if Active >= Quota then begin
      Exit(False);
    end;

    FActiveByKind[Kind] := Active + 1;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

function TCommonThreadPool.HasEligibleQuotaTask: Boolean;
var
  Pair: TPair<Integer, TQueue<IThreadTask>>;
  Kind, Active, Quota: Integer;
begin
  Result := False;
  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    for Pair in FQuotaQueues do begin
      if Pair.Value.Count = 0 then
        Continue;
      Kind := Pair.Key;
      if not FQuotaByKind.TryGetValue(Kind, Quota) then
        Continue;
      if not FActiveByKind.TryGetValue(Kind, Active) then
        Active := 0;
      if Active < Quota then
        Exit(True);
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

function TCommonThreadPool.TryTakeQuotaTaskAny(out AReservedKind: Integer): IThreadTask;
var
  Pair: TPair<Integer, TQueue<IThreadTask>>;
  Kind, Active, Quota: Integer;
begin
  Result := nil;
  AReservedKind := -1;

  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    for Pair in FQuotaQueues do begin
      if Pair.Value.Count = 0 then
        Continue;

      Kind := Pair.Key;

      if not FQuotaByKind.TryGetValue(Kind, Quota) then
        Continue;

      if not FActiveByKind.TryGetValue(Kind, Active) then
        Active := 0;

      if Active >= Quota then
        Continue;

      Result := Pair.Value.Dequeue;
      FActiveByKind.AddOrSetValue(Kind, Active + 1);
      AReservedKind := Kind;
      Exit;
    end;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

function TCommonThreadPool.TryTakeQuotaTaskByKind(Kind: Integer; out AReservedKind: Integer): IThreadTask;
var
  Q: TQueue<IThreadTask>;
  Active, Quota: Integer;
begin
  Result := nil;
  AReservedKind := -1;

  TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
  try
    if not FQuotaQueues.TryGetValue(Kind, Q) then
      Exit;

    if Q.Count = 0 then
      Exit;

    if not FQuotaByKind.TryGetValue(Kind, Quota) then
      Exit;

    if not FActiveByKind.TryGetValue(Kind, Active) then
      Active := 0;

    if Active >= Quota then
      Exit;

    Result := Q.Dequeue;
    FActiveByKind.AddOrSetValue(Kind, Active + 1);
    AReservedKind := Kind;
  finally
    TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
  end;
end;

procedure TCommonThreadPool.UpdateCpuUsage;
const
  CPU_SAMPLE_INTERVAL = 1000; // ms
var
  LNowTick, LLastSampleTick: UInt64;
begin
  if not FUseCpuUsage then
    Exit;

  LNowTick := TThread.GetTickCount64;
  LLastSampleTick := FLastCpuSampleTick;
  if (LNowTick >= LLastSampleTick) and (LNowTick - LLastSampleTick < CPU_SAMPLE_INTERVAL) then
    Exit;

  FCPU.TrySample(FCachedCpu);
  FLastCpuSampleTick := TThread.GetTickCount64;
end;

procedure TCommonThreadPool._CancelByOwner(Owner: UIntPtr);
var
  P: Integer;
  Task: IThreadTask;
  Tmp: TQueue<IThreadTask>;
begin
  if Owner = 0 then
    Exit;

  for P := 0 to PRIORITY_MAX do begin
    TLockDiagnostics.CriticalSectionEnter(FQueueLocks[P], 'TCommonThreadPool.Queue');
    try
      Tmp := TQueue<IThreadTask>.Create;
      try
        while FQueues[P].Count > 0 do begin
          Task := FQueues[P].Dequeue;
          if Task.Owner = Owner then begin
            Task.Cancel;
            IncMetric(Task.Kind, FMetrics[Task.Kind].Canceled);
          end
          else
            Tmp.Enqueue(Task);
        end;

        while Tmp.Count > 0 do
          FQueues[P].Enqueue(Tmp.Dequeue);
      finally
        Tmp.Free;
      end;
    finally
      TLockDiagnostics.CriticalSectionExit(FQueueLocks[P], 'TCommonThreadPool.Queue');
    end;
  end;
end;

function TCommonThreadPool._GetWorkerStats: TThreadPoolWorkerStats;
begin
  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    Result.MinWorkers := FMinWorkers;
    Result.MaxWorkers := FMaxWorkers;
    Result.TotalWorkers := FWorkersTotal;
    Result.BusyWorkers := Max(0, FWorkersBusy);
    Result.IdleWorkers := Max(0, FWorkersIdle);
    Result.BaseWorkers := FBaseCount;
    Result.QuotaWorkers := FQuotaCount;
    Result.DynamicWorkers := FDynamicCount;
    Result.BurstWorkers := FWorkersBurst;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;
end;

procedure TCommonThreadPool._RegisterTaskKind(
    AKind: Integer;
    const AName: string;
    MaxWorkers: Integer;
    RateCapacity, RateRefillPerSec: Int64;
    DefaultPriority: Byte
);
var
  Cfg: TTaskKindConfig;
begin
  Cfg.Name := AName;
  Cfg.MaxWorkers := MaxWorkers;
  Cfg.RateCapacity := RateCapacity;
  Cfg.RateRefillPerSec := RateRefillPerSec;
  Cfg.DefaultPriority := EnsureRange(DefaultPriority, 0, PRIORITY_MAX);

  FTaskKinds.AddOrSetValue(AKind, Cfg);

  SetKindQuota(AKind, MaxWorkers);
  SetRateLimit(AKind, RateCapacity, RateRefillPerSec);
end;

procedure TCommonThreadPool._Stop(Wait: Boolean);
var
  W: TWorker;
  I: Integer;
  Q: TQueue<IThreadTask>;
begin
  TInterlocked.Exchange(FGlobalStopping, 1);
  if FStopping or FStopped then
    Exit;

  FStopping := True;
  FAcceptingStopped := True;

  TLockDiagnostics.CriticalSectionEnter(FWorkerCS, 'TCommonThreadPool.Worker');
  try
    for W in FWorkers do
      W.SignalExit;
    for W in FBurstWorkers do
      W.SignalExit;
  finally
    TLockDiagnostics.CriticalSectionExit(FWorkerCS, 'TCommonThreadPool.Worker');
  end;

  if Wait then begin
    for W in FWorkers do
      W.WaitFor;
    for W in FBurstWorkers do
      W.WaitFor;

    // Release any unconsumed queued tasks (and their captured interfaces/leases)
    // once all workers have exited, before caller teardown frees SymbolSource.
    for I := 0 to PRIORITY_MAX do begin
      if FQueueLocks[I] <> nil then begin
        TLockDiagnostics.CriticalSectionEnter(FQueueLocks[I], 'TCommonThreadPool.Queue');
        try
          if FQueues[I] <> nil then
            FQueues[I].Clear;
        finally
          TLockDiagnostics.CriticalSectionExit(FQueueLocks[I], 'TCommonThreadPool.Queue');
        end;
      end;
    end;

    if FQuotaCS <> nil then begin
      TLockDiagnostics.CriticalSectionEnter(FQuotaCS, 'TCommonThreadPool.Quota');
      try
        if FQuotaQueues <> nil then
          for Q in FQuotaQueues.Values do
            if Q <> nil then
              Q.Clear;
      finally
        TLockDiagnostics.CriticalSectionExit(FQuotaCS, 'TCommonThreadPool.Quota');
      end;
    end;
  end;

  FStopped := True;
end;

initialization

finalization
  if Assigned(TCommonThreadPool.FInstance) then
    FreeAndNil(TCommonThreadPool.FInstance);

end.
