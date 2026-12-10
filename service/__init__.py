"""录波台诊断服务包：用随服务交付的自有 Linux ELF 样例实跑两类诊断。

* ``service.orchestrator`` / ``service.server`` / ``service.cli``：
  主线程换核诊断（``sample/recorder`` ELF）。
* ``service.snapshot_diag`` / ``service.snapshot_cli``：
  帧簿在线快照诊断（``sample/frame_book`` ELF，fork 死锁复现 + escort 护航）。
"""

__version__ = "2.0.0"
