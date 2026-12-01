# 提审材料（dbx-store）

这两个目录镜像 [`t8y2/dbx-store`](https://github.com/t8y2/dbx-store) 的目录结构，提 PR 时把文件复制到对应位置：

- `publishers/zbg-pro.json` → `publishers/zbg-pro.json`（首次提交需要，publisher 记录）
- `candidates/pro.zbg.dbx-redis.json` → `candidates/pro.zbg.dbx-redis.json`（候选元数据）

## 注意

- 本仓库里 `candidates/pro.zbg.dbx-redis.json` 中的 `targets` 由**本地 macos-arm64 实测**的 `.dbxp`（`dist/pro.zbg.dbx-redis-0.1.0-darwin-arm64.dbxp`）填写，只含 `darwin-arm64`。
- `windows-amd64` 的 `sha256` / `size` 必须在 CI 的 windows runner 上跑出来才能确定，因此以 Release 附件里的 `release-candidates.json` / `<plugin-id>.json`（`.github/workflows/release.yml` 的 publish job 生成）为准；提交前用它们覆盖本文件的 `targets`。
- `sha256` 与 `size` 必须精确对应**未签名**的 `.dbxp` 字节，签名工作流会校验，不匹配直接拒绝。
- 不要提交 `.dbxp` 二进制、私钥或 Token。
