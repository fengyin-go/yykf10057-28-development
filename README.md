# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 转办凭据与复核单（`/api/transfer`）

调度任务原先只记录执行节点，转办凭据补上承办归属与转交权限的核对入口。数据落在独立的 `runtime/transfer.sqlite3`，每个接口都是一次事务。

- `POST /api/transfer/tasks`：登记校验任务并逐行落承办归属，返回原承办节点回执（`receipt.token`）。
- `POST /api/transfer/handoffs`：班组主管批准转办凭据，`scope=retain_rows` 保留转办前已正式受理（已上传依据）的行由原承办人办完，`scope=all_pending` 把尚待采纳的整行连同剩余事项整体交给接收节点；转办前已确认的行始终保留原核验者，不随移交改变。
- `POST /api/transfer/handoffs/{id}/accept`：接收节点受理后凭据生效并交割行归属，返回转办凭据 token；受理前任何节点都不能据此提交。另有 `reject`、`revoke` 由主管操作。
- `POST /api/transfer/evidence`：节点必须凭有效凭据提交某行校验依据，未取得该行资格（含转办后的原承办人）返回 403；同一依据重复发送按幂等返回原回执。
- `POST /api/transfer/adoptions`：确认采用某行结论。每行只能有一份被采用的结论且不可改动（409），结论记录实际采纳的核验节点与所用转办凭据。
- `GET /api/transfer/nodes/{node}/authority`：报告提交方据此核对节点当前承办行、复核范围与所持凭据（含是否已撤回）。
- `POST /api/transfer/reviews` 及 `/accept`、`/opinions`、`/revoke`：主管对指定行临时委派第三名质控员，复核凭据只对该行有效，质控员可提交复核意见但不能替承办节点改任何行；撤回后原签收与已完成意见全部保留。

