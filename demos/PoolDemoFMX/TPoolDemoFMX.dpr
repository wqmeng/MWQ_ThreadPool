program TPoolDemoFMX;

uses
  System.StartUpCopy,
  FMX.Forms,
  MainForm in 'MainForm.pas' {Form13},
  MWQ.ThreadPool.TaskKinds.Demo in 'MWQ.ThreadPool.TaskKinds.Demo.pas';

{$R *.res}

begin
  Application.Initialize;
  Application.CreateForm(TfrmThreadPoolDemo, frmThreadPoolDemo);
  Application.Run;
end.
