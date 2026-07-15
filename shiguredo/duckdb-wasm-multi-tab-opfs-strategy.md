# duckdb-wasm 複数タブ OPFS 対応戦略

## 結論

複数のタブから同じ OPFS 上の DuckDB を利用する場合、DuckDB と OPFS の `FileSystemSyncAccessHandle` を 1 個の DedicatedWorker に集約する。

SharedWorker はタブ間の RPC ブローカーとして動作し、DuckDB を実行する DedicatedWorker を 1 個だけ所有する。

```text
タブ A ─┐
タブ B ─┼─ SharedWorker ─ DedicatedWorker ─ DuckDB ─ OPFS
タブ C ─┘                       │
                                  └─ Web Lock
```

初期実装では、`AsyncDuckDB` の全 API を共有化しない。

統計専用の SharedWorker が既存の `AsyncDuckDB` を唯一のクライアントとして利用する。

この構成では、タブごとの DuckDB connection、DuckDB の message ID 変換、prepared statement の所有権管理が不要になる。

汎用的な `SharedAsyncDuckDB` は、統計専用 API の運用で必要性を確認してから実装する。

## 採用する構成

各タブは OPFS を直接開かない。

各タブは統計データを IndexedDB に保存し、SharedWorker へ新着を通知する。

SharedWorker は IndexedDB の未処理レコードをまとめ、既存の `AsyncDuckDB` を通じて DedicatedWorker へ書き込む。

DedicatedWorker は DuckDB、OPFS ハンドル、Web Lock を DB のオープンからクローズまで所有する。

```text
各タブ
  └─ SharedStatsDBClient
       ├─ IndexedDB へ統計レコードを保存
       └─ SharedWorker へ新着を通知
            └─ AsyncDuckDB
                 └─ DedicatedWorker
                      └─ DuckDB + OPFS + Web Lock
```

SharedWorker から DedicatedWorker を生成できるため、現在の duckdb-wasm Worker をほぼそのまま利用できる。

`FileSystemSyncAccessHandle` は DedicatedWorker で取得する。

SharedWorker 自身は OPFS の同期アクセスハンドルを取得しない。

## 初期実装の API

初期実装では、統計データの追加、永続化待ち、参照、クライアント終了だけを公開する。

```ts
interface SharedStatsDB {
    append(row: StatsRow): Promise<void>;
    appendBatch(rows: readonly StatsRow[]): Promise<void>;
    flush(): Promise<void>;
    query(request: StatsQuery): Promise<Uint8Array>;
    close(): Promise<void>;
}
```

`append()` と `appendBatch()` は、IndexedDB のトランザクションが完了した時点で成功とする。

これらの API は、DuckDB への反映完了を待たない。

`flush()` は、呼び出した時点で IndexedDB に保存済みの統計レコードが DuckDB に反映されるまで待つ。

`query()` は生の SQL 文字列ではなく、用途ごとに定義した `StatsQuery` を受け取る。

生の SQL を公開すると、DDL、破壊的操作、長時間クエリーによって共有 writer を停止できるため、初期実装の対象外とする。

`close()` は DB 全体を閉じず、呼び出したタブの MessagePort だけを閉じる。

## 統計レコード

統計レコードには、再送を識別する `eventId` とスキーマの変更を識別する `schemaVersion` を含める。

```ts
type JSONValue =
    | null
    | boolean
    | number
    | string
    | readonly JSONValue[]
    | { readonly [key: string]: JSONValue };

interface StatsRow {
    eventId: string;
    tabId: string;
    measuredAt: number;
    sequenceNumber: number;
    schemaVersion: number;
    payload: JSONValue;
}
```

`payload` を `unknown` にすると、循環参照や `BigInt` など、JSON として保存できない値が混入する。

そのため、クライアントは IndexedDB へ保存する前に `payload` を検証する。

`eventId` には UUID など、タブと再起動をまたいで重複しない値を使用する。

`sequenceNumber` はタブ単位の欠測検出に使用する。

`measuredAt` は測定時刻を保持し、バッチ処理の実行時刻を測定時刻として使用しない。

## IndexedDB の耐久キュー

各タブは統計レコードを IndexedDB に保存してから SharedWorker へ通知する。

通知の欠落を正しさの条件にしないため、SharedWorker は起動時、接続時、通知受信時に未処理レコードを確認する。

処理順序は次のとおりとする。

1. タブが IndexedDB へ統計レコードを保存する
2. IndexedDB の commit 後に SharedWorker へ新着を通知する
3. SharedWorker が未処理レコードを取得する
4. SharedWorker がレコードを件数とバイト数の上限で分割する
5. DedicatedWorker が 1 バッチを DuckDB の 1 トランザクションで書き込む
6. DuckDB の commit 完了後に IndexedDB から対象レコードを削除する

1 秒のタイマーはバッチをまとめるための最適化として使用する。

バックグラウンドタブや Worker のタイマーはブラウザーによって抑制されるため、タイマーの実行を永続化の条件にしない。

バッチには、経過時間だけでなく、最大レコード数と最大バイト数を設定する。

長期間処理されなかったキューを単一の巨大なトランザクションで書き込まない。

## DuckDB への冪等な書き込み

DuckDB 側では `event_id` を主キーにする。

再送時は `ON CONFLICT DO NOTHING` を使用する。

```sql
INSERT INTO stats
SELECT *
FROM incoming
ON CONFLICT (event_id) DO NOTHING;
```

SharedWorker は、Arrow IPC で一時 staging table にバッチを取り込み、同じ connection 上のトランザクションで `stats` テーブルへ反映する。

DuckDB の commit 後、IndexedDB から削除する前に Worker が終了した場合、同じレコードが再送される。

この再送は `event_id` によって重複登録されない。

commit 結果が不明な場合も、IndexedDB のレコードを削除せず再送する。

## 不正レコードの隔離

1 件の不正レコードによってキュー全体が停止しないようにする。

バッチの書き込みが決定的なデータエラーで失敗した場合、SharedWorker はバッチを分割して失敗するレコードを特定する。

失敗したレコードは IndexedDB の dead-letter store へ移動する。

dead-letter store には、失敗理由、試行回数、最終試行時刻を保存する。

一時的な OPFS エラーや Worker 再起動は dead-letter の対象にせず、上限付き指数バックオフで再試行する。

IndexedDB の quota 超過はタブへ通知し、統計データを保存できなかったことを呼び出し元が検出できるようにする。

## Web Lock の責務

Web Lock は、通常のタブ間共有を直列化するためには使用しない。

SharedWorker が通常のタブ間共有を単一化するためである。

Web Lock は、別系統の DedicatedWorker が同じ OPFS DB を開く事故を検出するために使用する。

対象となる事故は次のとおりである。

- 異なる SharedWorker の URL または name から同じ DB を開く
- 新旧のアプリが異なる SharedWorker として同時に動作する
- 従来 API が SharedWorker を介さず DedicatedWorker を生成する
- 同じロック規約を採用した別コンポーネントが同じ OPFS パスを開く

Web Lock は協調ロックである。

同じロック名を使用しない外部ライブラリーを強制的に停止する機能ではない。

外部ライブラリーとの競合に対する最終防衛線は、`createSyncAccessHandle()` が取得する OPFS の排他ロックである。

従来の DedicatedWorker も Web Lock の対象にするため、SharedWorker 専用コードではなく、ブラウザー版 Worker の OPFS OPEN 経路にロック処理を追加する。

## ロック名

ロック名は正規化した OPFS パスから生成する。

```text
duckdb-wasm:opfs:/stats.db
```

正規化処理では、プロトコル、先頭スラッシュ、連続スラッシュ、空のパス要素、区切り文字を統一する。

ロック名の生成と OPFS ファイルの解決は、同じ正規化関数を使用する。

Web Lock のスコープは、厳密には同一オリジンだけでなく、ブラウザーの storage bucket とストレージ分割の規則に従う。

異なる storage bucket は異なる OPFS を参照するため、同じロック名であっても同じファイルを保護するものではない。

## Web Lock の取得期間

Web Lock は OPFS ハンドルの取得前から DB のクローズ完了まで保持する。

SQL の実行中だけロックを取得する方式は採用しない。

DuckDB を開いている間は、ページキャッシュ、カタログ、WAL、トランザクションの状態がメモリー上に保持されるためである。

ロック取得待ちは無期限にしない。

古いアプリが DB を保持している場合、一定時間で `DATABASE_BUSY` を返す。

OPEN の成功、OPEN の失敗、ロック取得の失敗を別の結果としてクライアントへ返す。

## DedicatedWorker の状態管理

DedicatedWorker は DB の状態を明示的に管理する。

```text
idle → acquiring-lock → opening → open → closing → closed
                                  └────→ failed
```

同時に複数の OPEN 要求を受信した場合、最初の要求だけが初期化を開始する。

2 番目以降の要求は、正規化済みの設定が一致するときだけ同じ初期化 Promise を待つ。

比較対象は次のとおりである。

- OPFS DB パス
- DuckDB Wasm の URL
- DedicatedWorker の URL
- pthread Worker の URL
- duckdb-wasm のプロトコルバージョン
- access mode
- `maximumThreads`
- OPFS と永続化に影響する DuckDB 設定

設定オブジェクトはプロパティー順に依存しない形式へ正規化してから比較する。

OPEN 中に CONNECT や QUERY を受信した場合、OPEN 完了まで待つか、状態エラーを返す。

DB のライフサイクル操作は直列化し、OPEN と CLOSE が並行して実行されないようにする。

## OPEN 失敗時の後始末

現在の OPFS 準備処理は、DB ファイルと WAL ファイルのハンドルを順番に取得する。

WAL ファイルの取得に失敗すると、先に取得した DB ファイルのハンドルが残る可能性がある。

OPEN 処理では、登録済みハンドルと準備中ハンドルの両方を追跡する。

次のいずれかが失敗した場合、取得済みのすべてのハンドルを flush/close する。

- OPFS ルートの取得
- DB ファイルのハンドル取得
- WAL ファイルのハンドル取得
- DuckDB へのファイル登録
- DuckDB の OPEN
- Wasm の初期化

後始末が完了した後に Web Lock を解放し、OPEN の失敗を返す。

## DB クローズ要求

DedicatedWorker の WorkerRequest に `CLOSE_DATABASE` を追加する。

クローズ順序は次のとおりとする。

1. SharedWorker が writer connection と query connection を閉じる
2. DedicatedWorker が新規要求の受け付けを停止する
3. DuckDB が未完了トランザクションをロールバックする
4. DuckDB が DB インスタンスを reset/close する
5. OPFS の DB ファイルと WAL ファイルを flush/close する
6. Web Lock の callback を終了する
7. `CLOSE_DATABASE` の成功応答を返す
8. SharedWorker が DedicatedWorker を終了する

`dropFiles()` は、OPFS 上のファイルを削除する操作ではなく、duckdb-wasm のファイル登録とハンドルを破棄する操作として使用する。

DedicatedWorker を終了した後に `dropFiles()` を呼び出しても、要求を送信できない。

すべての後始末は `terminate()` より前に完了させる。

## SharedWorker のクライアント管理

統計専用 API では、タブごとの DuckDB connection を作成しない。

SharedWorker が writer connection と必要な query connection を所有する。

各 MessagePort には `clientId` と RPC の request ID だけを割り当てる。

RPC の応答は要求元の MessagePort へ直接返すため、DuckDB Worker の message ID をタブごとに変換する必要はない。

クライアントの `close()` は MessagePort を閉じるだけであり、SharedWorker の DuckDB connection を閉じない。

MessagePort にはすべてのブラウザーで利用できる確実な切断通知がないため、タブの明示的なクローズだけで DB 全体の寿命を管理しない。

## SharedWorker の寿命

最初に接続したタブを特別扱いしない。

最初の接続を受けた SharedWorker が DuckDB の初期化を開始する。

最初のタブが閉じても、別のタブが SharedWorker を参照している間は、SharedWorker と DedicatedWorker を利用できる。

すべてのタブが閉じても、ブラウザーが SharedWorker を終了する時刻は即時とは限らない。

そのため、「最後のタブが閉じた直後に OPFS ハンドルが解放される」ことを仕様として保証しない。

ブラウザーが Worker を終了した場合、OPFS ハンドルと Web Lock は解放される。

`pagehide` や `beforeunload` で非同期の DB クローズ完了を待たない。

タブ終了時の耐久性は、終了処理ではなく、`append()` が先に完了した IndexedDB の commit によって保証する。

SharedWorker の `extendedLifetime` は、最後のタブが閉じた後も Web Lock の保持時間を延ばすため、初期実装では使用しない。

## 障害時の動作

DedicatedWorker が異常終了した場合、ブラウザーはその Worker が保持していた Web Lock と OPFS ハンドルを解放する。

SharedWorker は DedicatedWorker の異常終了を検出し、処理中のバッチを未完了として扱う。

SharedWorker は上限付きバックオフの後、新しい DedicatedWorker で DB を再オープンする。

OPFS ハンドルの解放が遅延して `NoModificationAllowedError` が発生した場合、短時間の再試行を許可する。

DuckDB は再オープン時に WAL から復旧する。

commit 結果が不明な統計レコードは、IndexedDB に残したまま `eventId` 付きで再送する。

SharedWorker 自体が終了した場合、次に接続したタブが新しい SharedWorker を起動する。

新しい SharedWorker は IndexedDB の未処理レコードを走査し、処理を再開する。

## デプロイ

SharedWorker、DedicatedWorker、Wasm はアプリと同一オリジンから配信する。

現在の duckdb-wasm が提供する CDN 上の Worker を直接指定せず、必要なアセットをアプリと同じオリジンに配置する。

Worker の URL はすべて絶対 URL に正規化して SharedWorker へ渡す。

CSP の `worker-src` で SharedWorker と DedicatedWorker の配信元を許可する。

blob URL を利用する場合だけ `worker-src` に `blob:` を追加する。

SharedWorker の URL には、コンテンツハッシュを含めない安定した URL を使用する。

SharedWorker の name には DB 識別子を含める。

```ts
new SharedWorker(sharedWorkerURL, {
    name: "duckdb-opfs:stats-v1",
    type: "module",
});
```

同じ name で異なる SharedWorker の URL を指定すると、既存 Worker の再利用ではなくエラーになる場合がある。

新しいタブが実行中の古い SharedWorker へ接続する場合に備え、最初の RPC をプロトコルバージョン付きの HELLO とする。

プロトコルまたは DB 設定が一致しない場合、SharedWorker は初期化を続行せず、古いタブを閉じて再読み込みする必要があることを返す。

## 対応ブラウザー

対象ブラウザーごとに次の機能を実行時に確認する。

- SharedWorker
- SharedWorker からの DedicatedWorker 生成
- OPFS
- `FileSystemSyncAccessHandle`
- Web Locks API
- IndexedDB

SharedWorker を利用できないブラウザーでは、タブごとに同じ OPFS DB を開くフォールバックを実装しない。

初期フォールバックは IndexedDB への保存だけを継続し、DuckDB への取り込みを保留する。

BroadcastChannel と Web Lock によるタブリーダー選出は、タブ終了時の引き継ぎとライフサイクル管理が増えるため、初期実装の対象外とする。

## 使用しない方式

### タブごとに同じ OPFS DB を開く方式

既定の `createSyncAccessHandle()` は排他ロックを取得する。

最初のタブがハンドルを保持している間、別のタブによる同じファイルのオープンは失敗する。

### `readwrite-unsafe` を使用する方式

複数の DuckDB インスタンスで同じ DB と WAL を開かない。

SQL の実行を Web Lock で直列化しても、各インスタンスのページキャッシュ、カタログ、WAL、トランザクションの状態は共有されない。

### SQL 実行中だけ Web Lock を取得する方式

DuckDB は SQL を実行していない間も OPFS ハンドルと内部状態を保持する。

ロックは DB の OPEN から CLOSE まで保持する。

### unload 時のクローズに依存する方式

タブの終了時に非同期処理が完了する保証はない。

統計レコードの耐久性は、IndexedDB への先行書き込みで確保する。

## テスト戦略

既存の単一ページ向け OPFS テストとは別に、Playwright を使用した複数ページ E2E テストを追加する。

iframe だけでは、実タブの終了、バックグラウンド化、Worker の寿命を十分に再現できない。

同一 BrowserContext 内で複数の Page を開き、同じオリジンとストレージを共有する。

最低限、次のケースを Chrome、Firefox、WebKit で確認する。

- 2 タブの同時初期化
- 5〜20 タブからの継続的な書き込み
- 最初に開いたタブの終了
- writer 処理中の要求元タブの終了
- すべてのタブを終了した後の再オープン
- SharedWorker の強制終了
- DedicatedWorker の強制終了
- DuckDB の commit 直前と直後の終了
- DuckDB の commit 後、IndexedDB の削除前の終了
- WAL リカバリー
- 異なる DB 設定の拒否
- 異なる SharedWorker name からの二重 OPEN
- 従来の DedicatedWorker からの二重 OPEN
- Web Lock の取得タイムアウト
- OPFS ハンドル解放遅延時の再試行
- event ID の重複と欠落の検査
- 不正レコードの dead-letter への隔離
- IndexedDB の quota 超過
- 長時間停止後の大量キューの分割処理

異常終了の試験では、テストビルドだけで利用できる障害注入ポイントを設ける。

障害注入ポイントは、DuckDB の commit 前、commit 後、IndexedDB の削除前、OPFS ハンドルのクローズ前に配置する。

通常ビルドには障害注入 RPC を含めない。

## 実装順序

### 第 1 段階

DedicatedWorker の OPFS ライフサイクルを修正する。

- Web Lock の取得と解放
- `CLOSE_DATABASE` の追加
- OPEN/CLOSE の状態管理
- OPEN 失敗時の全ハンドル解放
- close/reopen のテスト
- 二重 OPEN のテスト

### 第 2 段階

統計専用の SharedWorker を実装する。

- SharedStatsDBClient
- SharedWorker の RPC
- 既存 `AsyncDuckDB` を使用する DedicatedWorker 管理
- 設定の正規化と HELLO
- writer connection と query connection の管理

### 第 3 段階

IndexedDB の耐久キューを実装する。

- `eventId` による冪等処理
- バッチ書き込み
- `flush()`
- 起動時の再処理
- dead-letter store
- quota とバックプレッシャーの通知

### 第 4 段階

複数ブラウザーの E2E テストと障害注入試験を追加する。

運用で必要な監視項目として、キュー長、最古レコードの経過時間、最終 commit 時刻、再試行回数、dead-letter 件数を出力する。

### 第 5 段階

統計以外の用途で必要性が確認できた場合、`AsyncDuckDB` の transport を抽象化する。

この段階で、SharedWorker の MessagePort を `AsyncDuckDB` の transport として利用できるようにする。

汎用共有モードでは、connection、prepared statement、pending query、登録ファイル、グローバル操作の所有権を broker が検証する。

## 汎用 transport へ拡張する場合の注意

DedicatedWorker と MessagePort は終了方法とエラー通知が異なる。

transport の `close()` だけで両者を抽象化すると、DedicatedWorker 全体の終了とクライアント MessagePort の終了が同じ意味になる。

汎用 transport では、メッセージ送信、イベント購読、クライアント切断、Worker 全体の終了を別の操作として定義する。

既存の `AsyncDuckDB` は Worker エラー時に pending request を reject せず削除しているため、transport 抽象化時にエラー伝播も修正する。

共有モードでは、次の操作をクライアントへ直接公開しない。

- `reset()`
- `dropFiles()`
- 異なる設定での `open()`
- Worker 全体の `terminate()`
- 別クライアントが所有する connection の操作
- 別クライアントが所有する prepared statement の操作

共有モードの `terminate()` は、自分の connection と MessagePort を閉じる操作として別名で提供する。

## コストの見積もり

既存の見積もりは試作には妥当だが、現行の OPFS テストには再オープン検証が無効な箇所と、終了順序が逆の箇所がある。

そのため、ライフサイクル修正と低レベルテストを含めて見積もる。

- Web Lock、`CLOSE_DATABASE`、失敗時 cleanup：3〜5 人日
- 統計専用 SharedWorker の試作：3〜5 人日
- IndexedDB キュー、復旧、dead-letter：5〜10 人日
- 複数ブラウザーと障害注入試験：5〜10 人日
- AsyncDuckDB 全 API の共有化：3〜6 週間
- upstream 品質、互換性、文書化：4〜8 週間

統計専用 API の実運用までを含めると、1〜2 週間は下限であり、ブラウザー試験と障害処理を含む現実的な範囲は 2〜4 週間である。

## 完了条件

初期リリースは、次の条件をすべて満たした時点で完了とする。

- 同じ OPFS DB を開く DedicatedWorker が常に 1 個である
- OPEN 前から CLOSE 完了まで Web Lock を保持する
- OPEN の全失敗経路で DB と WAL のハンドルが解放される
- タブ終了後も IndexedDB に保存済みの統計レコードが失われない
- commit 結果が不明なレコードを再送しても重複しない
- 1 件の不正レコードがキュー全体を停止させない
- SharedWorker と DedicatedWorker の異常終了後に自動復旧する
- Chrome、Firefox、WebKit の複数ページ試験が成功する
- 新旧設定の競合が無期限待ちにならず、明示的なエラーになる

## 参考資料

- [DuckDB Concurrency](https://duckdb.org/docs/current/connect/concurrency)
- [HTML Standard: Web Workers](https://html.spec.whatwg.org/multipage/workers.html)
- [File System Standard](https://fs.spec.whatwg.org/)
- [Web Locks API](https://w3c.github.io/web-locks/)
- [MDN: SharedWorker](https://developer.mozilla.org/en-US/docs/Web/API/SharedWorker)
- [MDN: FileSystemFileHandle.createSyncAccessHandle()](https://developer.mozilla.org/en-US/docs/Web/API/FileSystemFileHandle/createSyncAccessHandle)
