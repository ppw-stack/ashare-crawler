#!/usr/bin/env bash
set -euo pipefail

# 参考 ppw-stack/medialab & ppw-stack/llmgw 配置 main 分支保护规则与 Ruleset。
# 注意：GitHub Free 仅支持公开仓库；私有仓库需升级 GitHub Pro 后执行本脚本。

REPO="${1:-ppw-stack/ashare-crawler}"

echo "Configuring classic branch protection on ${REPO} (main)..."
gh api --method PUT "repos/${REPO}/branches/main/protection" --input - <<'EOF'
{
  "required_status_checks": {
    "strict": false,
    "contexts": [
      "backend (ruff + mypy + pytest)",
      "compose (配置语法)",
      "Kody Code Review"
    ]
  },
  "enforce_admins": true,
  "required_pull_request_reviews": {
    "dismiss_stale_reviews": true,
    "require_code_owner_reviews": false,
    "required_approving_review_count": 1
  },
  "restrictions": null,
  "allow_force_pushes": false,
  "allow_deletions": false
}
EOF

echo "Creating protect-main ruleset on ${REPO}..."
gh api --method POST "repos/${REPO}/rulesets" --input - <<'EOF'
{
  "name": "protect-main",
  "target": "branch",
  "enforcement": "active",
  "conditions": {
    "ref_name": {
      "include": ["refs/heads/main"],
      "exclude": []
    }
  },
  "rules": [
    { "type": "deletion" },
    { "type": "non_fast_forward" },
    {
      "type": "pull_request",
      "parameters": {
        "required_approving_review_count": 1,
        "dismiss_stale_reviews_on_push": true,
        "require_code_owner_review": false,
        "require_last_push_approval": false,
        "required_review_thread_resolution": false
      }
    }
  ]
}
EOF

echo "Done! Branch protection and protect-main ruleset applied to ${REPO}."
