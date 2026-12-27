# mslotd 実行設計

## 目的と契約

1. 申告した CPU、GPU、メモリの合計に従ってジョブを流す。
2. マシンの資源はユーザーのジョブに使う。スケジューラ自身が CPU やメモリを消費してジョブの取り分を削らない。そのためイベントがない間は周期起床しない。
3. Ctrl-C、取消、daemon の再起動で予約やユーザープロセスを取り残さない。

実使用量を制限する仕組みではない。CPU は tasks × CPUs/task、メモリと GPU は申告値を加算する。
個人の macOS と Linux が対象であり、敵対的な同 UID のコードを隔離するものではない。
Linux の両監督者同時消失は、daemon が delegated cgroup を持つ場合に回収する。
delegation のない起動（手動の daemon など）では切り離された子孫が残り、未確認の表示になる。
この条件は未解決の不具合である（[#1](https://github.com/yor-dev/mslotd/issues/1)）。
macOS でも、両監督者を失った後に group を離れた子孫は残る（[#2](https://github.com/yor-dev/mslotd/issues/2)）。
復旧は所有を証明できない process を終了しないため、無関係な process を誤って終了する条件（[#2](https://github.com/yor-dev/mslotd/issues/2)）は解消した。
残り得ることは job の理由 KeeperLostOrphansUnconfirmed で示す。目的3の子孫回収は、これらの条件で未達である。

| 不変条件 | 所有者と機構 | 検査と未達事項 |
|---|---|---|
| 総量を決めるのは daemon だけ | AppConfig の起動時 snapshot と Config/Start 応答 | daemon_configuration、検出0回、再起動前の設定一貫性 |
| 不明な容量で新規開始しない | unavailable_reason と既存予約の分離 | configuration_failures。照会・取消・回収は継続 |
| 申告総量を超えない | Engine の Phase と Reservation | declared_resources、backfill、全量資源の待機・枠再利用 |
| Terminal 前にユーザー task の子孫を回収する | JobProcesses の native ownership、復旧の GroupIdentity、Linux の job cgroup | macOS の同署名 ID のユーザー子孫（[#2](https://github.com/yor-dev/mslotd/issues/2)）、delegation のない Linux の両監督者同時消失（[#1](https://github.com/yor-dev/mslotd/issues/1)）で未達 |
| eligible job を空き枠で待たせない | 状態変更が要求する scheduling pass | quiet_liveness、launch failure、親と step の終了 |
| 補助障害で task の結果を失わない | 純粋な Session、回収と保存の継続 | keeper の故障境界と faults |
| 無関係な process を終了しない | OS adapter の帰属照合 | macOS は帰属だけで signal しない。Linux は pidfd で PID 再利用を閉じた。macOS の確認から kill までの窓（[#4](https://github.com/yor-dev/mslotd/issues/4)）は未達 |
| readiness を消費または退役させる | Channel、JobConnections、JobProcesses | closing peer、出力 EOF、idle_states |
| 無入力時に周期起床しない | DeadlineBook、無期限 poll | 0/1000 Pending、全状態の idle gate |
| Pending client の停止で予約を作らない | hold と独立した client_suspensions、StartingStalled | Pending の Ctrl-Z/fg/hold/release。Starting の client 所有 attempt は client の状態を確認し、SIGSTOP なら ClientStopped で取り消す。Ctrl-Z は対象外 |
| 配送失敗を成功にしない | Terminal の OutputFailed | output_delivery_failure_is_failed_and_blocks_afterok |
| label の行長でメモリを増やさない | 転送スレッドの最大8192 byteと line_start | label_memory、複数 rank の byte 完全一致 |
| 親の終了は step の Terminal を待つ | Engine の親子関係と Draining | daemon 有無の step 終了検査 |
| 独立した mslotd sbatch を親と一緒に終了しない | 別の AttemptId と所有者 | independent_batch |

検証済みの条件と未検証の条件は混同しない。実行・調査記録は `tmp/experiments/fixes/report.md`、
独立検証は `tmp/experiments/verify-r14/report.md` とそこから参照する報告に置く。

## 状態と資源の所有者

Engine だけが実行状態、親子関係、予約を変更し、Store が SQLite へ保存する。
AttemptId は job と generation であり、保存した attempt と異なる結果を区別する。

| Phase | 保持するもの | 会計 |
|---|---|---|
| Pending | 適格性と投入情報 | 予約なし |
| Starting | 任意の Reservation | CONFIGURING/CF |
| Running | Reservation と PGID | RUNNING/R |
| Draining | Reservation、PGID、最初の終了理由 | COMPLETING/CG |
| Terminal | Completion と終了理由 | 予約なし |

使用量は Starting、Running、Draining の Reservation の和である。step は親の予約を借りる。
結果を採用し、全 step が Terminal になってから予約を解放する。
--requeue の batch は KeeperLost の回収後に generation を進めて Pending に戻す。削除 partition による NodeDown は、partition が戻った daemon 起動時に再投入する。
通常の失敗終了を自動再試行しない。自動再投入は5回までで、次の消失は JobHeldAdmin で保留する。
release で新しい attempt を許可する。--no-requeue はこれを無効にする。既定は無効である。
終了値と signal を区別し、補助 process の終了値で task の確定結果を上書きしない。

Store は一つの配列を一つの transaction で投入する。全要素の行と配列の関連付けが commit されるまで公開しない。
途中の失敗では全行を rollback する。作成途中の未参照 script directory は残り得るが、実行できる job は残さない。
ジョブの実行データ、task identity、結果はローカル filesystem に置く。
Docker の検査では MSLOTD_ROOT を container の native filesystem に置き、host の bind mount には置かない。

## 起動とゲート

Pending の attached job は client が ticket lock で所有する。batch は daemon が開始時に keeper を作る。
Pending の batch ごとに process は置かない。実行時は anchor と worker を分ける。
anchor は attempt lock と native ownership を保ち、worker は task、gate、lease、daemon 接続、出力を扱う。
anchor は元の job stderr を別 FD に保存し、自身と worker の fd 2 を attempt directory の keeper.log へ向ける。
保存 FD は task の pre_exec で fd 2 に複製するか、label 転送先としてだけ使う。exec failed は task の stderr に残す。

1. client は ticket lock を取り、SubmitAttached を送る。同じ ticket の再送は同じ job を返す。
2. Engine は Starting と予約を保存し、client へ Start を返す。同じ AttemptId で二重に fork しない。
3. client は lease socketpair を作り anchor を起動する。batch は daemon が lock を連続保持して anchor に渡す。
4. anchor は自身の PGID へ移ってから worker を起動する。元の client PGID は bootstrap 引数で渡す。
5. worker は gate 待ちの task を作り、GroupIdentity を fsync/rename で保存して Registered を送る。
6. daemon は Running と PGID を同じ保存境界で確定し、Go と KeeperBound をそれぞれ返す。
7. worker は生存 anchor に release を確認し、Go がある時だけ gate を開ける。gate EOF はユーザーコードを実行しない。

GroupIdentity の保存に失敗したら gate を開けない。group.json がない復旧は、ユーザーコードが gate を越えていない状態として扱う。
Client 所有の Pending/Starting で EOF を先に採用した場合は ClientGone にし、予約を解放する。
Running の保存が先なら keeper が所有し、lease EOF による停止・回収を待つ。

自己起動は `runtime::executable::command` に集約する。Linux は `/proc/self/exe` を使い、arg0 は mslotd にする。
pathname を rename で置換しても、動いている daemon/client と同じ実行イメージで helper を起動する。
macOS は current_exe を使う。責任帰属を独立させる prepare の再 exec も同じ helper の実行 path を使う。

`__task` は一度 exec された内部 helper であり、gate 待ちと SLURM_TASK_PID 設定後に user command へ exec する。
fork 前に列挙した FD を pre_exec で閉じる。pre_exec は close、dup2、fcntl、signal 等だけを行う。
1 task と --input=0 は rank 0 の stdin を継承し、他 rank は /dev/null にする。
複数 task の既定/all は client が入力を読み、専用 socket と task ごとの pipe へ配る。
input module が32 KiBの未送信上限、EOFとEPIPE、readinessの退役を持つ。
worker の配送 thread は join を待たず、worker 終了時に kernel が止める。
複数 task では client に端末前景を残し、背景 client は端末を poll/read しない。
task の PGID は keeper の外に置く。

## 終了と出力

keeper の Session は Gated、Running/Paused、Stopping/Killing、Draining、Delivering、Publishing、Published を区別する。
interface は `on(Event) -> Option<Effect>`。停止期限は一つの deadline field に保持し、Stop 再送で延長しない。

取消では SIGCONT の直後に SIGTERM を送り、停止中の task にも handler を実行させる。猶予の満了で SIGKILL にする。
利用者が明示した Signal には SIGCONT を足さない。lease EOF は直ちに停止と回収を始める。
全 root task の終了を観測したら親の step 終了を通知し、native 所有者が残存子孫を回収する。
その後 root を reap し、必要な出力配送を待って Drained を保存する。

anchor の状態は Active、Drained、Published。worker の D 要求で子孫を回収し、空を確認して A を返す。
Drained でだけ P(result) を受け付け、結果を fsync/rename して応答する。
JobProcesses::held の失敗は、gate を閉じ、既存の finish で作成途中の task と所有子孫を回収してから、
既存の publish と result.json に LaunchFailed(原因) を保存する。回収自体を確認できなければ公開せず、通常の所有者消失復旧に任せる。
会計と mslotd scontrol には原因を残し、attached client も stderr に表示して非ゼロで終了する。
worker 消失時は anchor が回収して KeeperLost を保存する。worker 自身は KeeperLost を公開して commit を待たない。
この順序により attempt lock の解放待ちと復旧の相互待ちを避ける。

label は転送スレッドが行頭に prefix を付ける。source ごとに最大8192 byteと line_start を保持し、
mutex の内側で配送する。自然終了では全配送を待って join する。取消の猶予満了と client 消失では
abandon で join をやめ、結果保存後の worker 終了で blocked thread も kernel が終了させる。
利用者が止めた後の未配送を OutputFailed にしない。自然終了時の配送失敗は OutputFailed として保存する。
EPIPE は生存 task へ SIGPIPE を送る。reap 済みの PGID へは送らない。

完了の正本は mpsc/atomic に置き、通知 socketpair は wake::notification で両端を nonblocking にする。
通知 writer の WouldBlock は既に通知が残っていることを表す。配送自体は blocking のままにする。
出力 EOF と完了通知は Session の phase に関係なく消費し、完了した FD は poll から退役させる。

## 所有者消失後の証拠と復旧

GroupIdentity は、所有者を失った後の回収に渡す保存情報である。
pgid、started、epoch、root task の PID/birth を持ち、macOS は開始時の責任者の signing ID と attribution binary path の文字列も持つ。
保存 group については、boot/PID namespace、root の PID/birth、現在の PGID が一致する時だけメンバーを終了する。
保存番号だけで無関係な group を終了しない。

Linux の通常回収は anchor と worker の二重 subreaper による。直下の children list と採用した孤児を辿り、
pidfd の終了イベント後にだけ次を読む。管理する root の終了 status は finish まで残し、その他の zombie は SIGCHLD で reap する。
片方の監督者だけが消失した場合は、生存する subreaper が所有を引き継ぐ。

macOS の通常回収は、生存 anchor の responsibility に一致する同 UID の process を終了し、NOTE_EXIT を待つ。
復旧では worker が開始時に一つの attribution から読み取った signing ID と binary path を保存し、
保存 group の外に残った process を次の条件で「未確認」として選ぶ。

1. P の responsible PID が P 自身である。
2. P の attribution の signing ID と binary path の文字列が、それぞれ保存値と等しい。
3. P が、daemon 自身でも、未終端 attempt の保存済み anchor でも worker でもない。

比較する path は、開始時と復旧時に attribution から読んだ文字列であり、stat しない。
current_exe、proc_pidpath、inode、現在の daemon のコード識別とは比較しない。
読み取れない process は候補にしない。保存値のどちらかがない時も orphan の走査は行わない。
3 の生存者は GroupIdentity の anchor と worker の PID/birth で除外する。開始前に group.json がない
attempt の anchor はこの集合に入らず、復旧が同じ瞬間に走ると未確認として出ることがあるが、signal は送らない。
path と signing ID はプログラムを識別するが、attempt の所有を証明しない。そのため候補へは signal を送らない。

保存した帰属の文字列は、hard link 別名、rename 置換、別署名 ID への置換、旧 inode の hard link を残す置換、
Cargo 配置で所有者の死後も変わらなかった。orphan の選別に開始時刻は使わない。
responsibility の persistent identifier は同じ signing ID の別コードで衝突したため、代替の所有証拠には採用していない。
実測の証拠は `tmp/experiments/r12/`、`tmp/experiments/r13/`、独立検証の `tmp/experiments/verify-r14/` に置く。

復旧の入口は `recovery::drain` の一箇所である。保存 group を回収してから、保存 group の外の候補を数える。
SIGKILL も終了待ちも行わない。周期走査はしない。
戻り値の bool は、必要な保存値があり、未確認の候補が残っていないかを表す。
保存 signing ID または binary path がない場合、Linux で orphan の所有情報が得られない場合、
または macOS で候補が残る場合は false とする。daemon は job ごとに未確認を1行記録し、
job の理由を `KeeperLostOrphansUnconfirmed` にする。`mslotd scontrol show job` の Reason、
`mslotd sacct -o Reason`、`mslotd squeue -O Reason`（または `mslotd squeue -o '%r'`） でこの理由を読める。
保存 group の読取・走査の失敗は Result のエラーとして報告する。true は全子孫の消失を証明しない。

- [#2](https://github.com/yor-dev/mslotd/issues/2): 復旧は、disclaim して独立した責任者として起動した
  mslotd CLI の補助孤児や、保存値と同じ path・署名 ID を持つ別コードの孤児を終了しない。
  誤終了は起きた条件で解消した。代わりに、所有を証明できない子孫は残る。
- [#2](https://github.com/yor-dev/mslotd/issues/2): mslotd と同じ署名 ID のユーザー子孫が元 group を離れ、
  両監督者を失うと、条件3の廃止により未確認の候補として表示される。回収はされず、子孫は生存する。
  生きている anchor と区別する所有証拠はないため、signal は送らない。

macOS と Linux のどちらでも、両監督者を失った後に元 group を離れた子孫は残り得る。
復旧の false はその可能性を利用者へ示すが、子孫の回収そのものは未解決である（#1 と同じ種類）。
通知 command が daemon 死亡後も detach して残る場合も、macOS の復旧はそれを終了しない。
通常の launchd 起動なら補助子孫で誤終了条件が成立しない、という以前の限定も不要になった。

通常の CLI は prepare の disclaim 対象ではない。Terminal に帰属する通常起動では、CLI の補助子孫の帰属 path は Terminal であり、保存値に一致しない。
launchd の daemon は独立した責任者だが、未終端 attempt を持たない daemon 自身と、生存 attempt の anchor と worker は
条件3で除外する。同じ binary の別 daemon はこの除外に含まれない。候補になっても signal は送らない。
R14 の FIFO 待ち notify shell は daemon 死亡後に消失しており、その検査では孤児が残らなかった。
notify は任意の shell command であり、detach を禁止していない。daemon 死亡後も残る補助子孫は、
未確認として表示され得るが、終了されない。

KeeperLost の結果は、保存済みでも直接 Terminal にしない。attached、batch、Abort、起動時の復元、
未接続 owner の lock 解放は同じ復旧へ集約する。結果の採用は回収処理後に行い、親は全 step の Terminal を待つ。
公開済みの通常結果は確定値として採用し、keeper の OS 上の exit status で上書きしない。

Linux の daemon は、自分の cgroup が delegated なら attempt ごとに `job-<id>-<generation>` を作り、
`GroupIdentity.cgroup` に絶対 path を保存する。anchor は worker と task を fork する前に自分の PID を
その `cgroup.procs` へ書く。移動には移動元との共通祖先の書き込み権限も要るため、ssh など logind の
session からは直接書けない。そのときは user manager に `AttachProcessesToUnit`
（unit は daemon の unit、sub-cgroup は job の cgroup）で移してもらう。どちらも失敗しても job は
失敗させず、cgroup を使わないものとして扱う。このとき anchor は job の stderr に警告を出し、
`GroupIdentity.cgroup` を保存しないので、両監督者の消失は `KeeperLostOrphansUnconfirmed` になる。
cgroup は cpu.max、memory.max などの資源制限を書かず、プロセスの追跡だけに使う。
両監督者が消えても cgroup は残るため、復旧は `cgroup.kill` に 1 を書いて `cgroup.procs` が空になるまで待つ。
空になれば回収を確認できたとし、空にならなければ `KeeperLostOrphansUnconfirmed` にする。
job の終端では `cgroup.kill` の後に、task が作った sub-cgroup を下から順に消してから `rmdir` し、
まだ消せない path は次の daemon event で再試行する。
daemon の起動時には、非終端 attempt の保存 path 以外の `job-*` を kill して消す。周期走査は置かない。
systemd user service の unit は `Delegate=yes` を持ち、`mslotd service start` で入る。
手動の `mslotd daemon` など delegation のない起動では cgroup を作らず、従来通り未確認の表示になる。
この場合に元 group を離れた子孫が残ることは未解決の不具合である（[#1](https://github.com/yor-dev/mslotd/issues/1)）。
`cgroup.kill` がない kernel でも cgroup を使わず、同じ未確認の表示に戻る。
RT シグナル50〜64の SigIgn を目印にする案は採用しない。同じ15 bitを持つ無関係な孤児と区別できず、
job IDの剰余も32767件周期で衝突する。Go は起動時に値を消し、非対話 Bash の trap にも副作用がある。

PID の再利用に対する回収の signal は、Linux では pidfd で閉じる。`signal_identity` は `pidfd_open` で
handle を取り、その後に `/proc` の開始時刻を再確認し、`pidfd_send_signal` を送る。PID が再利用されていれば
開始時刻の不一致で送らず、元の process が先に終了していれば fd が元の process を指すため `ESRCH` になる。
`signal_owned`、`finish_owned`、`drain_group` はこの helper を使う。
macOS は pidfd に相当する公開 API がないため、`signal_identity` が signal の直前に PID と開始時刻を読み直し、
不一致なら送らない。読み直しから `kill` までの間に PID が再利用される時間は残る。これは未解決の不具合であり、
直ったとは扱わない（[#4](https://github.com/yor-dev/mslotd/issues/4)）。R43 以降、macOS の orphan 候補には
signal を送らない。生存中の task group への signal は、group leader が reap 前の child であるため PID の
再利用は起きず、group 単位の `kill` を維持する。

## 接続、端末、待機

JobConnections が client/keeper/observer の接続索引を所有し、Engine が lifecycle を所有する。
ConnectionKey と AttemptId により古い EOF、再送、FD 再利用を区別する。古い切断で新しい binding を消さない。
Channel は部分 frame を保持し、POLLIN を EAGAIN まで読み、送信待ちの時だけ POLLOUT を要求する。
EOF/HUP/ERR/NVAL は一度受理して退役させる。closing peer は返信の排出だけを待ち、追加入力で spin しない。

Pending client の Ctrl-Z は client_suspensions に保存し、ack 後に client を停止する。hold とは別である。
Running の Ctrl-Z は task へ送り、停止観測を client へ返す。fg の SIGCONT と terminal request で前景を task へ渡す。
端末が既に外側 shell へ戻っていたら上書きしない。背景 read/ioctl の SIGTTIN/SIGTTOU も前景権限を確認して処理する。
macOS の /bin/stty は SIGTTOU 後の EINTR を再試行しないため失敗する場合がある。
macOS で interactive client を `kill -9` すると、外側の shell も終了する場合がある（[#3](https://github.com/yor-dev/mslotd/issues/3)）。keeper の回収と外側 shell の生存は別の問題である。
client 所有の attempt が Starting になったら、`StartingStalled` を2秒後に置く。期限では ticket の PID と
接続時に保存した開始時刻を照合し、一致する client の kernel 状態を読む。停止（`T`）なら
`end_unstarted(ClientStopped)` で `CANCELLED` にし、予約を解放する。動いている client は遅い起動として
期限を延ばし、取り消さない。PID が再利用されていれば停止と判断しない。
Ctrl-Z は client が SIGTSTP を捕まえて `client_suspensions` に保存する既存の経路を使う。Ctrl-Z で
client が停止している間は、期限が来ても取り消さない。Ctrl-Z の動きは変えない。
停止した client は resume 後に daemon から `ClientStopped` の理由を受け取り、非ゼロで終わる。

| 期限 | 発生する理由 |
|---|---|
| BeginReached | 未来の begin |
| PlannedDurationExpired | Pending があり、予約の予定終了が未来にある |
| ResumeGraceEnded | 未接続 owner の復旧確認 |
| StartingStalled | client 所有の Starting で client の状態を確認する |
| RetryConnectAt | 接続が切れている間の再接続 |
| SubmissionExpires | attached client の未受理の投入が3秒を超えた時 |
| AcceptRetryAt | EMFILE/ENFILE の後の accept 再開 |
| ReconcileAt | 保存・投影失敗の再試行 |
| Session deadline | 最初の停止猶予 |

要求と期限がなければ poll は無期限である。壁時計の期限は WallTimer、単調時計の期限は poll timeout で待つ。
予定時間を超えている job を定期的に起こさない。時間超過を終了条件にはしない。
投入の受理後は SubmissionExpires を取り消す。受理後の再接続にはこの期限を使わない。
正常な idle には retry deadline を置かない。接続不在の再試行は100msから最大1秒まで backoff する。

復旧の owner 確認では lock の busy を生存の証明にしない。猶予後は __wait-lock 子が blocking flock を待ち、解放を通知する。
不要になった waiter は終了して reap する。listener の FD 上限は起動時に可能なら4096へ上げる。
EMFILE/ENFILE 後は listener を一時的に外し、接続解放または名前付き期限で再開する。

## スケジューリングと照会

状態、適格性、順序、容量が変わったら pass を要求し、poll 前に要求がなくなるまで処理する。
query、通常 Signal、同値更新、古い EOF、送信継続などの no-op では scheduling を走らせない。

Planner は PlanningRow を読む。申告資源、配列、優先度、投入時刻、hold、client_suspended、
begin、dependency と singleton に必要な name/user だけを含む。attached、command、cwd、script、export_env は含めない。
予約は ActiveReservation、依存状態は state/start_time の狭い読み取りを使う。

配列への依存は保存された全要素を狭いstate/start_time射影で読む。afterokは全成功、afteranyは全終了、afternotokは全終了かつ失敗あり、afterは全開始（取消も成立）を要求する。array_indexは単一要素を選ぶ。

indexed EXISTS で空き枠に入る Pending の有無を確認し、可能性があれば共通の EASY planner を使う。
先頭一件だけの別 admission は置かない。配列 group の巡回、priority、依存、exclusive、GPU と全 submission 経路は同じ規則を通す。

GPU の空きは台ごとのかけら（shard）数で数える。-G は台の全かけら、--gres=shard:N は1台の N かけらを取る。使う GPU は Planner が選び、開始処理は Plan.gpu_ids をそのまま使う。shard は空きの少ない GPU に詰め、待機中の先頭ジョブには使用中の GPU から割り当て、空いた GPU を backfill に残す。

QueryService は ReadView だけを持ち、状態変更や Store の書込み API を持たない。
Reason は snapshot から計算し、全 Pending 行へ反復 UPDATE しない。開始予測も利用者が要求した時だけ計算する。
mslotd sbatch -W は対象 submission の完了購読を待ち、全会計を繰り返し照会しない。

## 採用しない手段と未検証事項

環境タグと FD は env 消去・close_fds で失われるため、所有者消失後の正の証拠にしない。
同じ session・開始時刻だけによる推測は無関係な孤児も一致する。NOTE_FORK は速い double fork の子 PID を識別できない。
実行 file の path を現在の inode へ照合する方法は binary 置換で参照先が変わるため、macOS の orphan 識別には使わない。
hosted path と hosted team ID の設定は entitlement なしの ad-hoc binary で EPERM となり、responsibility_init を先行させても使えなかった（`tmp/experiments/r15/`）。
attempt ごとの hard link で path を変える案は、macOS のプライバシー機構が job ごとに別 client と扱う恐れがあるため採用しない。
独立した出力 process、通知の周期走査、planner の重複した専用経路は必要ない。

macOS は disclaim により Terminal の責任帰属を切る。mslotd srun/mslotd salloc の TCC 許可と Local Network の扱いが
Terminal から mslotd へ変わる可能性がある。Apple TN3179 の responsible code の説明が根拠である。
`mslotd srun -t 1 ls ~/Documents` で macOS の確認画面が出ることを利用者が確認した。Local Network は未検証である。
許可待ちの間も予約を保持する。launchd 起動の notify は daemon 死亡後に shell 自体が消えることを確認した。
通知が daemon 異常死後も完遂する保証はない。notify の失敗で確定した job 結果を変更しない。

実機 sleep/reboot、実 GPU、時計の手動変更は未検証である。macOS の壁時計から連続時計への変換は arm 時点のもので、
無イベント中の時計 jump に即時追従しない。これを隠す固定 tick は置かない。
検査対象はユーザー task の子孫であり、Terminal の瞬間に全ての内部 helper と通知 command が消える保証ではない。
EOF、失われた端末、出力媒体の障害を成功した配送としては扱わない。回収の bool と Terminal は、前述の未解決条件では全子孫の消失を表さない。

## Slurm の意味と対応範囲

受理する command、option、環境変数、書式を実装の都合で Slurm と黙って違う意味にしない。未対応は明確なエラーにする。
意図した例外は必須の予定時間と、実使用量を制限しないことの2つだけである。
対応する値と未対応の組合せは [対応指定](slurm-compatibility.md) に記す。OS の所有者回収に残る不具合は前述の Issue で追跡する。
JobRecord::allocation は --exclusive の全 CPU と GPU partition の全 GPU、要求したメモリを計算し、予約・GPU ID・会計・環境変数で共用する。
確定した割当 CPU/GPU 数を jobs に保存し、終了後や設定変更後の会計も当時の値を読む。既存 DB には nullable な列を追加する。step は親の確定した割当を借り、独立した予約は作らない。
Slurm の入力環境変数の名前の集合は公式 man page から記録し、文書化された未実装の入力指定は拒否する。未知の環境名はSlurmと同様に無視する。値の解析は既存の clap と mslotd sbatch の共通 parser に任せる。
SLURM_JOB_NAME は step の名前と区別し、SLURM_SUBMIT_DIR は -D 後の cwd と区別する。job の所有ユーザーは USER の申告ではなく OS の effective UID から読む。

## CLI の境界

照会だけは起動時に SIGPIPE を既定へ戻す。mslotd sacct、mslotd squeue、mslotd sinfo、mslotd scontrol show の途中で reader が閉じても、Rust の stdout panic にしない。
mslotd srun/mslotd salloc の socket と signal の経路はこの設定を通さない。起動名による dispatch はなく、mslotd の明示 subcommand だけを clap で解析する。
既定の表は最後の列を切り詰めない。-o の percent 書式は区切りと literal を保ち、%T と %t、%C、%N と %R を区別する。
未実装の幅指定はエラーにする。-O は名前で列を選び、mslotd squeue は最小20文字、mslotd sinfo は最大20文字の既定幅で表示する。mslotd sinfo -N のノード名は全体を表示する。
mslotd squeue は Pending の同じ配列を集約し、--array で要素ごとに出す。mslotd sinfo -N は node と partition の組合せごとに出し、同じ host の資源を二重加算しない。
BeginTime だけで待つ job の StartTime は保存した BeginTime を表示する。
mslotd sacct は時間窓と job の生存期間の重なりを読む。-j がなければ既定の開始はローカル日の午前0時、-j があれば全履歴を対象にする。
明示時刻と状態を組み合わせた過去の状態照会は未対応として拒否する。
mslotd sacct -j は保存済みの step も返し、-X は割当だけを選ぶ。別の .batch/.extern 会計行は保存していない。
--pty と --unbuffered は1 task が継承した端末を使う場合に対応する。新しい PTY の作成は未対応であり、エラーにする。stdin の既定/all は全taskへ同じbyteを配送する。
--input=0 は rank 0 だけ、--input=none は全 task の stdin を /dev/null にする。明示 signal は既定で step へ、-b で script の root だけへ、-f で native 所有の子孫全体へ配送する。
-f では step client を除外し、step worker へ直接一度配送する。
監督者や lease owner を signal して回収へ変えてしまわないためである。
anchor PID は worker 起動時に固定して渡し、消失後の getppid() を所有者と見なさない。
step のない batch への既定 signal は無操作で成功する。

job_reference が numeric ID、array_index、parent.step を実際の行 ID へ解決する。
裸の array ID は全要素、array_index は単一要素。mslotd squeue の既定は実行中・待機中の active state であり、--all は partition の範囲だけを変える。--states=all は終了後5分以内のジョブも含める（Slurm の MinJobAge の既定値と同じ）。それより古い履歴は mslotd sacct、または -j で ID を指定して読む。
配列全体という選択範囲を IDs と共に保持し、要素が一つでも全体として扱う。
control module が操作と選択範囲を受け、適用可否、IPC、出力の順序を引き受ける。hold/release と name/partition/priority 更新は Pending のみ、
取消と時間更新は未終了の要素へ適用する。全体指定は対象外の件数を出す。hold/release と Pending 限定の更新で対象外があれば、適用できる変更の後に非ゼロを返す。適用先がゼロの場合と単一指定の対象外もエラーにする。
全体取消は未開始の要素を先に、ID の逆順で処理する。全変更が終わるまで標準出力へ書かず、BrokenPipe は成功として終了する。
同一ユーザーの daemon への既存の個別 request を使い、全体操作専用の IPC は置かない。

内側 mslotd srun の task 数は CLI と Store の両方で割当以下・正数を検査し、指定値を step に保存する。
値を省略した場合は親の task 数を使う。batch と mslotd salloc は割当の task 数と実際の起動数を分ける。
Execution.tasks は batch script と allocation shell で1、mslotd srun で要求 task 数にする。
script の引数は shell_join した投入 command に保存し、開始時に shlex で argv へ戻して保存 script の後へ渡す。shebang のない script と DOS 改行は投入時に拒否し、bash への暗黙の切替をしない。
mslotd salloc は既存の SLURM_JOB_ID があっても独立した割当を作る。mslotd srun は既存割当が無効ならエラーとし、別の割当へ読み替えない。
mslotd srun の step は caller の cwd を使い、ntasks・CPU/task・名前を指定できる。
step の既定CPUは親の全割当、--exact と明示 -c は N*C、--overlap は共有である。
Starting/Running/Draining の非overlap分を引いて開始し、収まらない step は client 所有の Pending で待つ。
step 終了で schedule を要求し、周期起床は置かない。ホスト予約は親の分だけである。
step の --mem/-G/--gres は部分メモリ消費と GPU ID 分配を実装していないため明示エラーのままにする。

batch header の各行は shlex で shell word に分け、SbatchArgs から生成した CLI と同じ clap 定義で検査する。
変数・command は展開しない。閉じない引用符、未対応 option、余った token のエラーには script path と行番号、問題の指定を含める。
header、SBATCH_* 環境値、元の明示 CLI token を順に重ねて一度だけ最終解析する。既定値を token に戻さないため、
CLI の既定 false が header の明示 true を消すことはない。CLI 自体の重複指定は最初の通常解析で従来通り拒否し、header の重複は後の値を使う。
flag の環境値は空文字・yes・非ゼロ数で有効にし、exclusive は空文字だけを受理する。CLI の内部 bool と環境値を同じ parser で混同しない。
環境名は clap の long 名から導出し、既存の配列環境名 SBATCH_ARRAY_INX だけを維持する。別の option 表や field ごとのマージ表は置かない。
--parsable/--wait も同じ定義と動作を使う。--wrap は script と競合する既存の clap 規則により header では拒否する。
解決した値は ResourceArgs::resolve で tasks・CPU/task・メモリの正数を検査する。配列の同時実行上限も正数を要求し、保存行を作る前に拒否する。

保存する時刻は Unix 秒のまま、CLI 入力は mktime、表示は localtime_r でローカル時刻へ変換する。
tm_isdst=-1 とし、夏時間の曖昧さは OS に任せる。now+N の既定は秒、-t の裸の値は分である。日付きの -t D-H と D-H:M は時と分として読む。秒付きの -t は分へ切り上げる。予定時刻超過で kill はしない。

## インストールと削除

本体の配置は `cargo install --git https://github.com/yor-dev/mslotd --locked`、
サービス登録は `mslotd service start` が所有する。Cargo.toml の repository が取得先である。
Rust 1.91 以上と Unix socket を要求し、Linux は `/proc` の mount が要る。WSL は未対応。NVIDIA 検出は `nvidia-smi` を使い、総量は設定でも指定できる。
start は current_exe() を canonicalize した絶対パスを plist/unit へ保存し、PATH や command -v を使わない。
設定と runtime の環境指定は追加しない。service、update、uninstall、config set/unset は環境の MSLOTD_ROOT と MSLOTD_CONFIG を拒否する。
runtime の既定 directory はサービス起動前に0700で作り、launchd の StandardErrorPath の親にする。
サービス定義は同じ directory の一時 file を完成させてから rename で置換する。
登録済みなら start は daemon を止めてから登録し直す。実行中の keeper と task は残る。
systemd が PID 1 でない Linux（`systemctl is-system-running` が offline、または `systemctl` を実行できず `/run/systemd/system` もない）では、start が `__supervise` を別 session で起動する。
supervisor は daemon の終了から1秒後に起動し直す。systemd が動いているのに登録へ失敗した場合は切り替えず、エラーにする。
supervisor は stdin で継承した `run/supervisor.lock` の flock を生存中ずっと保持する。stop は lock の保持を確かめてから、そこに書かれた PID へ SIGTERM を送るため、再利用された PID を誤って止めない。
daemon は親の終了で SIGTERM を受ける。stop は両方の lock が外れるまで待つ。keeper と task は残る。
unit file は本体 path の記録として書くが、supervisor が動いていなければ登録なしとして扱う。
stop は daemon を止め、自動起動の登録と定義 file を消す。keeper と task は残り、次の start で再接続する。登録がなければ not registered を出し、手動 daemon は止めない。
start と stop は、登録済み service の本体 path（launchd は `launchctl print` の program、systemd は `systemctl --user show` の ExecStart、読めなければ unit file の ExecStart）を current_exe() の canonical path と比較する。
違うときは service を止めず、両方の path を示して非ゼロで終わる。定義 file が消えていても、読み込まれている program が同じなら止める。
update、uninstall、config の再起動も同じ検査を通す。update は置換前後で path が同じなので止められる。
設定 file は NAME=value を1行ずつ書き、値は任意で二重引用する。shell 展開はしない。MSLOTD_CONFIG は別 file を指定し、process 環境は file より優先する。
更新は `mslotd update` が所有する。先に `cargo install --git <repository> --locked --root <一時 directory>`
で新しい本体を build し、成功してから置換と再登録を行う。
build が失敗したら cargo の出力をそのまま表示し、本体も service も不変のまま非ゼロで終わる。
登録があれば置換前に service を止める。macOS の旧 daemon が新本体を keeper として起動しないように、
止め、置換、再起動の順序を崩さない。登録がないのに daemon が動いている（手動起動）場合は拒否し、
先に daemon を止めるよう案内する。何も動いていなければ置換だけを行う。
置換は現在の本体（current_exe を canonicalize）と同じ directory へ一時 file を置いて rename で行う。
置換後の本体は元の位置にあり、`cargo uninstall` で消せることを保持する。
取り消しは `mslotd uninstall` が所有する。未完了ジョブを一覧して確認を求め、取消と回収を待ってから
service を消し、本体を `cargo uninstall --root <root> mslotd` で消す。root は `<root>/bin/mslotd` の root である。
一覧と取消はそれぞれ最大30秒で打ち切り、本体はこの配置以外からは動かさない。
cargo がない環境では本体の file を直接消す。端末でなければ --yes がない限り取り消さない。
daemon がなければ現在の本体で一時 daemon を起動し、既存の再接続・復旧経路を使う。
登録のない手動 daemon が動いているときは拒否し、何も消さずに先に止めるよう案内する。
一時 daemon とサービスの起動が重なっても daemon.lock が二重起動を防ぐ。
失敗・期限超過では理由と最終既知のジョブを表示し、登録・定義 file・本体を残す。
履歴（runtime）と設定 file は保持し、--purge を付けたときだけ消す。
`service stop --cancel-jobs` は持たない。同じ操作の経路を二つ持たない。
Linux の linger は登録時に有効化を試み、失敗は warning にし、削除時には無効化しない。
plist は XML escape、systemd unit は文字列 escape と % の二重化を行う。
systemd は実行パスの文字を変数展開しないよう固定の /usr/bin/env の引数として渡す。
この一時的な待機は、daemon の周期起床を追加するものではない。

## 設定変更の CLI

`mslotd config` は設定 file の path、file に書かれた値、daemon が実際に使っている値を表示する。
daemon が動いていないときはその旨を表示する。値は Config 応答の snapshot を使う。
`mslotd config set NAME=VALUE` は daemon が file を読むときと同じ値の型と条件で検査してから書き込む。
検査は config.rs に置き、CLI 側に別の規則を置かない。書き込みは一時 file と rename で行う。
file や directory がなければ作る。名前は file と同じ MSLOTD_* を使う。
値が同じなら file を書き換えず、再起動もしない。値が変わるときは該当行（重複時は最後）をその場で置き換え、ほかの行の順序を変えない。
`config unset NAME` は該当行を全て消す。set と unset は MSLOTD_ROOT を受け付けない。
現在の job と履歴が見えなくなる沈黙の変更を防ぐためである。必要なら利用者が file を直接編集する。
set と unset は環境の MSLOTD_ROOT と MSLOTD_CONFIG も拒否する。service が読む既定 file だけを編集するためである。
書き込み後、登録があれば service を start し直し、なければ daemon の再起動を案内する。変更がなければ再起動しない。
検査の失敗は書き込みの前に行うため、mkdir 後の DRAIN は起きない。

## 設定と容量の所有

RuntimePaths は接続先だけを読む。AppConfig の総量、GPU 型、partition、feature、ノード名は daemon だけが起動時に確定する。
command は Config 応答、attached は Start 応答の設定を使い、コマンド・task の起動では検出しない。
設定にない総量は daemon 起動時に一度検出する。自動検出の永続 cache と周期的な再試行は置かない。
設定の不正、未知の名前、読取失敗（ROOT が既知の場合）は unavailable_reason に集約する。
不明値を有効容量として使わず、mslotd sinfo は UNKNOWN/DRAIN と理由を表示する。新規投入と開始を止め、実行中の予約・照会・取消・復旧は継続する。
存在する nvidia-smi の失敗と GPU 0 台の報告は gpu_error に入れ、GPU partition だけを DRAIN にする。CPU partition は受付と開始を続ける。
GPU partition の Pending は ReqNodeNotAvail で残す。GPU 0 台とみなして partition を消すと NODE_FAIL になるため、検出失敗では消さない。
原因か設定を直して daemon を再起動すると再評価する。nvidia-smi がない場合の GPU 0 は検出失敗とは区別する。
MSLOTD_ROOT の既定は HOME/.local/share/mslotd であり cwd から作らない。設定 file が読めず ROOT も不明なら別 DB を選ばずエラーにする。設定 file を直すか MSLOTD_ROOT を既存 runtime に設定するまで、コマンドはエラーで止まり daemon は起動しない。
既知の MSLOTD_ROOT があれば設定 file 障害中も同じ daemon へ接続する。サービスは本体の既定 config と runtime root を使い、環境指定を追加しない。
GPU 型が不明なら型なし gpu:N とし、架空の型名を補わない。GPU partition だけが GPU を要求・表示する。CPU とメモリの予約は node 全体で共有する。

容量に入らない Pending は EASY の head reservation を作る前に除外する。CPU 不足は PartitionConfig、それ以外は None を理由とする。
総量が戻れば同じ Pending を再評価する。削除 partition の Pending は既存の Engine の回収・結果投影を使って NODE_FAIL/NodeDown へ進める。
DRAIN 中は設定から partition が消えたと判断しない。復元した未開始 attempt は通常の reconcile へ渡し、消失した実行と誤認しない。

MSLOTD_ROOT は local filesystem に置く。Docker host bind mount では SQLite I/O error が起きた。保存する submission 環境は秘密を含み得るので、directory と backup を保護する。

512 MiB の既定メモリ、明示時だけの requeue、保存済み終了ジョブの無期限照会は保持する。
幅指定、追加の時刻構文、mail、終了前 signal、binding、タスク別出力、拡張会計 field は実装しない。
そのためだけの型、module、IPC、schema 列は持たない。対応範囲は docs/slurm-compatibility.md に置く。


## 投入 process の実行 context

ProcessContext は投入した process の umask と AS、CORE、CPU、DATA、FSIZE、MEMLOCK、NOFILE、NPROC、RSS、STACK の soft limit を保存する。
CLI で一度読み、SubmitRequest、jobs の一つの JSON 列、Start の JobRecord、Execution で渡す。step は親の保存値ではなく、step を投入した shell の値を保存する。
worker は開始前に hard limit 以内か検査し、task の pre_exec で umask と soft limit を適用する。fork 後は syscall だけを呼ぶ。
ユーザー出力 file の作成にも保存した mask を使う。daemon の mask は作成を終えたら元に戻す。
SLURM_UMASK の明示値は octal の 0000〜0777 だけを受理する。適用できない limit を別の値に置き換えない。
旧投入で記録がない context は復元不能なので捏造せず、既存の起動 context を維持する。新しい --propagate 指定や daemon の総量への別の持ち主は作らない。
申告資源を OS limit に変換するものではない。既に shell が持つ制限の引き継ぎである。
