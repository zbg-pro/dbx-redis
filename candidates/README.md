# 提审材料（dbx-store）

这两个目录镜像 [`t8y2/dbx-store`](https://github.com/t8y2/dbx-store) 的目录结构，提 PR 时把文件复制到对应位置：

- `publishers/zbg-pro.json` → `publishers/zbg-pro.json`（首次提交需要，publisher 记录）
- `candidates/pro.zbg.dbx-redis.json` → `candidates/pro.zbg.dbx-redis.json`（候选元数据）

## sha256 / size 以 Release 为准

本文件里的 `targets` 只是**本地参考值**，提审前必须用 tag 构建出的 Release 附件（`release-candidates.json`，由 `.github/workflows/release.yml` 的 publish job 生成）整段覆盖：

- `windows-amd64` 的 `sha256` / `size` 只能在 CI 的 windows runner 上产出，本地无法生成。
- `darwin-arm64` 的本地值与 CI 值**也不保证逐字节相同**：`dbx-plugin package` 会用 npm 包内的 SDK 副本对 `github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk` 注入一条指向本机 npx 缓存绝对路径的 `replace`，该路径会被编进二进制；不同机器（含 CI runner）路径不同，产物 sha 因此不同。Go 工具链版本也会改变字节，所以 CI 固定 `go-version: 1.27.4` 且统一 `GOFLAGS=-buildvcs=false`。
- 因此：**提交 PR 前一定用 Release 里 `release-candidates.json` 的 `artifacts[].sha256/size` 覆盖本文件**。签名工作流会下载候选包并逐字节比对，不匹配直接拒绝。

其他规则：

- `sha256` 与 `size` 必须精确对应**未签名**的 `.dbxp` 字节。
- `url` 用 HTTPS，且指向本仓库 Release（不能指向 dbx-store 的 Release）。
- 不要提交 `.dbxp` 二进制、私钥或 Token。
