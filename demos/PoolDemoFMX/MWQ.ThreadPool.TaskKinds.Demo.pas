unit MWQ.ThreadPool.TaskKinds.Demo;

interface

uses
  MWQ.ThreadPool.Common;

const
  TASK_KIND_NORMAL    = 0;  // General-purpose work with no per-kind concurrency or rate limit.
  TASK_KIND_SAVECACHE = 1;  // Simulated cache persistence, limited to two concurrent workers.
  TASK_KIND_TRANSLATE = 10; // Simulated network translation, limited to three concurrent workers.

procedure InitDemoThreadPool(APool: TCommonThreadPool);

implementation

procedure InitDemoThreadPool(APool: TCommonThreadPool);
begin
  if APool = nil then Exit;
  // Zero limits leave normal work unconstrained by per-kind worker and token-bucket quotas.
  APool.RegisterKind(TASK_KIND_NORMAL, 'Normal Work', 0, 0, 0, 0);

  // Permit two concurrent workers; the token bucket holds 10 tokens and refills at 5 per second.
  APool.RegisterKind(TASK_KIND_SAVECACHE, 'Save Cache (Quota=2)', 2, 10, 5, 2);

  // Permit up to three concurrent workers; a separate token bucket limits the request rate.
  APool.RegisterKind(TASK_KIND_TRANSLATE, 'Translate (Quota=3)', 3, 20, 10, 3);
end;

end.
