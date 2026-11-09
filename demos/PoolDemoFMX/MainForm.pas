unit MainForm;

interface

uses
  System.SysUtils, System.Types, System.UITypes, System.Classes, System.Variants,
  System.SyncObjs, FMX.Types, FMX.Controls, FMX.Forms, FMX.Graphics, FMX.Dialogs,
  FMX.StdCtrls, FMX.Controls.Presentation, FMX.Layouts, FMX.Objects, FMX.Memo,
  FMX.ScrollBox, FMX.ListBox, FMX.Edit,
  MWQ.ThreadPool.Common,
  MWQ.ThreadPool.TaskKinds.Demo, FMX.Memo.Types;

type
  TfrmThreadPoolDemo = class(TForm)
    pnlTop: TPanel;
    btnStartProduce: TButton;
    btnStopProduce: TButton;
    pnlStatus: TPanel;
    tmrDashboard: TTimer;
    lytMain: TLayout;
    gbWorkers: TGroupBox;
    flowWorkers: TFlowLayout;
    gbQueues: TGroupBox;
    memStats: TMemo;
    lblProduceStatus: TLabel;
    lblVerification: TLabel;
    chkBurstTrigger: TCheckBox;
    procedure FormCreate(Sender: TObject);
    procedure FormDestroy(Sender: TObject);
    procedure btnStartProduceClick(Sender: TObject);
    procedure btnStopProduceClick(Sender: TObject);
    procedure tmrDashboardTimer(Sender: TObject);
  private
    FPool: TCommonThreadPool;
    FProducerThread: TThread;
    FProducing: Boolean;

    // Atomic totals used to verify that every submitted task finishes exactly once.
    FTotalTasksSubmitted: Int64;
    FTotalTasksFinished: Int64;

    // Dashboard tiles are created on demand to match the pool's observed worker count.
    FWorkerBoxes: TArray<TRectangle>;
    FWorkerLabels: TArray<TLabel>;
    procedure EnsureWorkerTileCount(Count: Integer);
    procedure DoTaskFinishedCallback(const ATask: IThreadTask; const AResult: TTaskResult;
      const ARetryCount: Integer; const AExecTimeUs: UInt64);
  public
  end;

var
  frmThreadPoolDemo: TfrmThreadPoolDemo;

implementation

{$R *.fmx}

{ TfrmThreadPoolDemo }

procedure TfrmThreadPoolDemo.FormCreate(Sender: TObject);
begin
  // Start with four base workers; the pool owns and shuts down its worker threads.
  FPool := TCommonThreadPool.Create(4);
  // Optional capacity settings are shown below; the active demo uses the burst limit.
//  FPool.MinWorkers := 4;
//  FPool.MaxWorkers := 32;
//  FPool.BurstLimit := 8;
//  FPool.UseCpuUsage := False; // Disable CPU gating when demonstrating queue-driven scaling.
  FPool.IdleTimeoutMs := 3000; // Retire eligible idle workers after three seconds.
  FPool.BurstLimit := 4;      // Allow up to four temporary burst workers above the base capacity.
  FPool.OnTaskFinished := DoTaskFinishedCallback;

  // Register task kinds on this pool instance so the demo remains independently configurable.
  InitDemoThreadPool(FPool);

  FTotalTasksSubmitted := 0;
  FTotalTasksFinished := 0;
  FProducing := False;
end;

procedure TfrmThreadPoolDemo.FormDestroy(Sender: TObject);
begin
  // Stop task production first, then join the producer before releasing the pool.
  FProducing := False;
  if Assigned(FProducerThread) then
  begin
    FProducerThread.Terminate;
    FProducerThread.WaitFor;
    FreeAndNil(FProducerThread);
  end;

  // Pool destruction stops workers and waits for them to finish before returning.
  FreeAndNil(FPool);
end;

procedure TfrmThreadPoolDemo.DoTaskFinishedCallback(const ATask: IThreadTask;
  const AResult: TTaskResult; const ARetryCount: Integer; const AExecTimeUs: UInt64);
begin
  // The callback may run on a worker thread, so update the shared completion total atomically.
  TInterlocked.Increment(FTotalTasksFinished);
end;

procedure TfrmThreadPoolDemo.btnStartProduceClick(Sender: TObject);
begin
  if FProducing then Exit;
  FProducing := True;
  btnStartProduce.Enabled := False;
  btnStopProduce.Enabled := True;
  lblProduceStatus.Text := 'Status: Producing a continuous task stream...';

  // Keep task generation off the UI thread; the timer reads pool metrics on the main thread.
  FProducerThread := TThread.CreateAnonymousThread(
    procedure
    var
      RandVal: Integer;
    begin
      while FProducing and (not TThread.CurrentThread.CheckTerminated) do
      begin
        RandVal := Random(100);

        // 10% urgent workload: priority 7 can trigger burst capacity when the option is enabled.
        if (RandVal < 10) and (chkBurstTrigger.IsChecked) then
        begin
          TInterlocked.Increment(FTotalTasksSubmitted);
          FPool.EnqueueFunc(
            function: Boolean
            begin
              Sleep(80 + Random(40)); // Simulate a longer operation so worker activity remains visible.
              Result := True;
            end,
            7, // Priority 7 is above the pool's minimum burst-trigger priority of 5.
            TASK_KIND_NORMAL
          );
        end
        // 35% quota workload: registration limits concurrent execution to two workers.
        else if RandVal < 45 then
        begin
          TInterlocked.Increment(FTotalTasksSubmitted);
          FPool.EnqueueFunc(
            function: Boolean
            begin
              Sleep(40 + Random(20));
              Result := True;
            end,
            2,
            TASK_KIND_SAVECACHE
          );
        end
        // 25% quota workload: registration limits concurrent execution to three workers.
        else if RandVal < 70 then
        begin
          TInterlocked.Increment(FTotalTasksSubmitted);
          FPool.EnqueueFunc(
            function: Boolean
            begin
              Sleep(30 + Random(20));
              Result := True;
            end,
            3,
            TASK_KIND_TRANSLATE
          );
        end
        // Remaining 30% is normal-priority work, providing a baseline throughput workload.
        else
        begin
          TInterlocked.Increment(FTotalTasksSubmitted);
          FPool.EnqueueFunc(
            function: Boolean
            begin
              Sleep(15 + Random(15));
              Result := True;
            end,
            0,
            TASK_KIND_NORMAL
          );
        end;

        // Periodically pause the producer to create small workload bursts instead of a flat stream.
        if (RandVal mod 15) = 0 then
          Sleep(10);
      end;
    end
  );
  FProducerThread.FreeOnTerminate := False;
  FProducerThread.Start;
end;

procedure TfrmThreadPoolDemo.btnStopProduceClick(Sender: TObject);
begin
  if not FProducing then Exit;
  FProducing := False;
  btnStopProduce.Enabled := False;

  if Assigned(FProducerThread) then
  begin
    FProducerThread.Terminate;
    FProducerThread.WaitFor;
    FreeAndNil(FProducerThread);
  end;

  btnStartProduce.Enabled := True;
  lblProduceStatus.Text := 'Status: Stopped; draining queued tasks...';
end;

procedure TfrmThreadPoolDemo.EnsureWorkerTileCount(Count: Integer);
var
  I: Integer;
  R: TRectangle;
  L: TLabel;
begin
  if Length(FWorkerBoxes) >= Count then Exit;

  SetLength(FWorkerBoxes, Count);
  SetLength(FWorkerLabels, Count);

  for I := 0 to Count - 1 do
  begin
    if FWorkerBoxes[I] = nil then
    begin
      R := TRectangle.Create(Self);
      R.Parent := flowWorkers;
      R.Width := 90;
      R.Height := 70;
      R.Margins.Rect := RectF(4, 4, 4, 4);
      R.XRadius := 6;
      R.YRadius := 6;
      R.Stroke.Color := TAlphaColors.Darkgray;
      R.Fill.Color := TAlphaColors.Lightgreen;

      L := TLabel.Create(R);
      L.Parent := R;
      L.Align := TAlignLayout.Client;
      L.TextAlign := TTextAlign.Center;
      L.TextSettings.Font.Size := 11;
      L.TextSettings.WordWrap := True;
      L.Text := Format('Worker #%d'#13#10'Idle', [I]);

      FWorkerBoxes[I] := R;
      FWorkerLabels[I] := L;
    end;
  end;
end;

procedure TfrmThreadPoolDemo.tmrDashboardTimer(Sender: TObject);
var
  Stats: TThreadPoolWorkerStats;
  Summ: TThreadPoolMetrics;
  I: Integer;
  Total, Finished: Int64;
  Remain: Int64;
begin
  if FPool = nil then Exit;

  // CheckScale can be called here when the application is responsible for driving scale checks.
//  FPool.CheckScale;

  Stats := FPool.GetStats;
  Summ := FPool.GetMetrics;
  Total := TInterlocked.Read(FTotalTasksSubmitted);
  Finished := TInterlocked.Read(FTotalTasksFinished);
  Remain := Total - Finished;

  // Refresh one tile per worker so the dashboard reflects current pool capacity and activity.
  EnsureWorkerTileCount(Stats.TotalWorkers);

  for I := 0 to High(FWorkerBoxes) do
  begin
    if I < Stats.TotalWorkers then
    begin
      FWorkerBoxes[I].Visible := True;

      // Worker indices are grouped by busy state; burst workers occupy the final indices.
      if I < Stats.BusyWorkers then
      begin
        // Busy workers are colored by role below: burst workers are red, regular workers orange.
        if I >= (Stats.TotalWorkers - Stats.BurstWorkers) then
        begin
          FWorkerBoxes[I].Fill.Color := TAlphaColors.Crimson; // Red identifies temporary burst capacity.
          FWorkerLabels[I].Text := Format('Worker #%d'#13#10'BURST', [I + 1]);
        end
        else
        begin
          FWorkerBoxes[I].Fill.Color := TAlphaColors.Orange; // Orange identifies a busy non-burst worker.
          FWorkerLabels[I].Text := Format('Worker #%d'#13#10'Busy', [I + 1]);
        end;
      end
      else
      begin
        // Idle workers remain visible and use green to distinguish available capacity.
        FWorkerBoxes[I].Fill.Color := TAlphaColors.Lightgreen;
        FWorkerLabels[I].Text := Format('Worker #%d'#13#10'Idle', [I + 1]);
      end;
    end
    else
    begin
      // Keep the tile arrays reusable, but hide indices that are no longer active after scale-down.
      FWorkerBoxes[I].Visible := False;
    end;
  end;

  // Rebuild the read-only report as one update to avoid repeated memo repainting.
  memStats.Lines.BeginUpdate;
  try
    memStats.Lines.Clear;
    memStats.Lines.Add('=== Worker Topology ===');
    memStats.Lines.Add(Format('Total workers: %d (Min: %d | Base: %d | Dynamic: %d | Burst: %d | Quota: %d)',
      [Stats.TotalWorkers, Stats.MinWorkers, Stats.BaseWorkers, Stats.DynamicWorkers,
       Stats.BurstWorkers, Stats.QuotaWorkers]));
    memStats.Lines.Add(Format('Busy workers: %d | Idle workers: %d', [Stats.BusyWorkers, Stats.IdleWorkers]));
    memStats.Lines.Add('');
    memStats.Lines.Add('=== Queue Depth ===');
    memStats.Lines.Add(Format('Runnable tasks awaiting workers: %d', [Summ.RunnableQueue]));
    memStats.Lines.Add(Format('Quota-limited tasks awaiting capacity: %d', [Summ.QuotaQueue]));
    memStats.Lines.Add(Format('Current total queue depth (QueueDepth): %d', [Summ.QueueDepth]));
    memStats.Lines.Add('');
    memStats.Lines.Add('=== Per-Kind Task Statistics ===');
    memStats.Lines.Add(FPool.DumpThreadPoolStats);
  finally
    memStats.Lines.EndUpdate;
  end;

  // Report a clean drain only after production has stopped and both pending-work counts reach zero.
  if (not FProducing) and (Remain = 0) and (Summ.QueueDepth = 0) then
  begin
    lblVerification.TextSettings.FontColor := TAlphaColors.Green;
    lblVerification.Text := Format('Drain complete: submitted %d, finished %d (no pending tasks)',
      [Total, Finished]);
  end
  else
  begin
    lblVerification.TextSettings.FontColor := TAlphaColors.Darkblue;
    lblVerification.Text := Format('Progress: submitted %d | finished %d | remaining %d',
      [Total, Finished, Remain]);
  end;
end;

end.
