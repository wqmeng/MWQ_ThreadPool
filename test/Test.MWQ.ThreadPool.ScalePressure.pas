unit Test.MWQ.ThreadPool.ScalePressure;

interface

uses
  DUnitX.TestFramework,
  System.Classes,
  System.SysUtils,
  System.SyncObjs,
  MWQ.ThreadPool.Common;

type
  [TestFixture]
  TThreadPoolScalePressureTests = class
  private
    FPool: TCommonThreadPool;
    FExecutedCount: Int64;
  public
    [Setup]
    procedure Setup;
    [TearDown]
    procedure TearDown;

    [Test]
    [TestCase('TidalScaleLoad', '5000,8')]
    procedure Test_HighFrequencyScale_NoDeadlock(const ATotalTasks: Integer; const AProducerCount: Integer);
  end;

implementation

{ TThreadPoolScalePressureTests }

procedure TThreadPoolScalePressureTests.Setup;
begin
  FExecutedCount := 0;
  // 初始化线程池：基础 2 个 Worker
  FPool := TCommonThreadPool.Create(2);

  // 核心压测配置：将空闲超时设为 1ms，使 Worker 一旦无任务立即符合缩容标准
  FPool.IdleTimeoutMs := 1;
  FPool.BurstLimit := 4;

  // 注册默认测试任务类型
  FPool.SetKindQuota(0, 0); // 不设限
end;

procedure TThreadPoolScalePressureTests.TearDown;
begin
  if Assigned(FPool) then
  begin
    // 验证销毁期能否在有/无残留状态下毫秒级正常清理退出
    FPool.Free;
    FPool := nil;
  end;
end;

procedure TThreadPoolScalePressureTests.Test_HighFrequencyScale_NoDeadlock(
  const ATotalTasks: Integer;
  const AProducerCount: Integer);
var
  LProducers: array of TThread;
  LTasksPerThread: Integer;
  I: Integer;
  LPressureDone: Boolean;
  LScaleThread: TThread;
  LStartTick: UInt64;
  LTimeoutOccurred: Boolean;
const
  TEST_TIMEOUT_MS = 25000; // 整个压测用例最大允许耗时 25 秒，超时即视为死锁
begin
  LTasksPerThread := ATotalTasks div AProducerCount;
  LPressureDone := False;
  SetLength(LProducers, AProducerCount);

  // 1. 启动一个高频触发缩容的主动巡检线程（模拟系统极高频调度场景）
  LScaleThread := TThread.CreateAnonymousThread(
    procedure
    begin
      while not LPressureDone do
      begin
        // 外部主动并发调用缩容测试
        FPool.CheckScale;
        Sleep(2);
      end;
    end);
  LScaleThread.FreeOnTerminate := False;
  LScaleThread.Start;

  // 2. 启动多个生产者线程并发投递任务，制造“脉冲潮汐”负载
  for I := 0 to AProducerCount - 1 do
  begin
    LProducers[I] := TThread.CreateAnonymousThread(
      procedure
      var
        J: Integer;
      begin
        for J := 1 to LTasksPerThread do
        begin
          FPool.EnqueueProc(
            function: Boolean
            begin
              TInterlocked.Increment(FExecutedCount);
              // 极短暂耗时，产生大量快速完成并返回 Idle 的 Worker
              Sleep(0);
              Result := True;
            end,
            0, // Priority
            0  // Kind
          );

          // 每投递 50 个任务微停顿，让 Worker 批量涌入 Idle 触发缩容淘汰
          if (J mod 50) = 0 then
            Sleep(3);
        end;
      end);
    LProducers[I].FreeOnTerminate := False;
    LProducers[I].Start;
  end;

  // 3. 等待所有生产者线程完成入队
  for I := 0 to AProducerCount - 1 do
  begin
    LProducers[I].WaitFor;
    LProducers[I].Free;
  end;

  // 4. 等待队列完全排空，并设置超时监控（防止 Worker 死锁导致测试用例永久挂起）
  LStartTick := TThread.GetTickCount64;
  LTimeoutOccurred := False;

  while TInterlocked.Read(FExecutedCount) < (LTasksPerThread * AProducerCount) do
  begin
    if (TThread.GetTickCount64 - LStartTick) > TEST_TIMEOUT_MS then
    begin
      LTimeoutOccurred := True;
      Break;
    end;
    Sleep(10);
  end;

  // 停止缩容巡检线程
  LPressureDone := True;
  LScaleThread.WaitFor;
  LScaleThread.Free;

  // 5. 断言验证
  Assert.IsFalse(LTimeoutOccurred, '压测超时：工作线程在 RetireIdleWorker 缩容或等待信号时疑似发生死锁！');
  Assert.AreEqual(Int64(LTasksPerThread * AProducerCount), TInterlocked.Read(FExecutedCount), '任务执行总数不一致，存在丢失任务。');

  // 6. 验证在大量缩容后，线程池的优雅终止能否顺利完成
  LStartTick := TThread.GetTickCount64;
  FPool.Stop(True);
  Assert.IsTrue((TThread.GetTickCount64 - LStartTick) < 3000, 'Stop(True) 耗时过长，线程未能干净退出。');
end;

initialization
  TDUnitX.RegisterTestFixture(TThreadPoolScalePressureTests);

end.
