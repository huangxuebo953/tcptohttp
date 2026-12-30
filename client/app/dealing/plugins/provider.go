package plugins

import "context"

type AccountInfo struct {
	ID         string `json:"account_id"`
	Name       string `json:"name"`
	No         string `json:"no"`
	CardNo     string `json:"card_no"`
	CashAmount any    `json:"cashAmount"`
}

type Provider interface {
	Name() string
	LookupAccountID(ctx context.Context, pid string) (AccountInfo, error)
	OperateAccount(ctx context.Context, in OperateInput) (*OperateResult, error)
}
