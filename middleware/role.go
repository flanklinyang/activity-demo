package middleware

import (
	"activity/pkg"

	"github.com/gin-gonic/gin"
)

// RequireRole JWT claims 中的 role 必须在允许列表内，否则 403
func RequireRole(roles ...string) gin.HandlerFunc {
	allowed := make(map[string]struct{}, len(roles))
	for _, r := range roles {
		allowed[r] = struct{}{}
	}
	return func(c *gin.Context) {
		roleRaw, _ := c.Get("role")
		role, _ := roleRaw.(string)
		if _, ok := allowed[role]; !ok {
			pkg.Fail(c, 403, "无权限执行该操作")
			c.Abort()
			return
		}
		c.Next()
	}
}
