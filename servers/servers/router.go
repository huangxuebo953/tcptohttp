package servers

import (
	"HttpToTcp/servers/controller"

	"github.com/gin-gonic/gin"
)

func NewRouter(manager *ClientManager) *gin.Engine {
	router := gin.Default()

	trade := controller.NewTrade(manager)
	tradeGroup := router.Group("/dealing")
	{
		tradeGroup.POST("/user/inquire", trade.Inquire)
	}

	access := controller.NewAccess(manager)
	accessGroup := router.Group("/access")
	{
		accessGroup.POST("/device/list", access.ListDevice)
		accessGroup.POST("/device/add", access.AddDevice)
		accessGroup.POST("/device/del", access.DelDevice)

		accessGroup.POST("/user/list", access.ListUser)
		accessGroup.POST("/user/save", access.SaveUser)
		accessGroup.POST("/face/save", access.SaveFace)
		accessGroup.POST("/user/del", access.DelUser)
	}

	return router
}
