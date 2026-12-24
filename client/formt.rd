 /access/user/save
 {
  "target_id": 34,
  "msg_type": 300,
  "success": true,
  "describe": "http",
  "content": "{\"employee_no\":\"10001\",\"name\":\"张三\",\"uuid\":\"5EBF537D-700B-4F69-B469-ABC720B2180B\"}"
}


/access/face/save
{
  "target_id": 34,
  "msg_type": 300,
  "success": true,
  "describe": "http",
  "content": "{\"employee_no\":\"10001\",\"uuid\":\"5EBF537D-700B-4F69-B469-ABC720B2180B\",\"file_name\":\"10001.jpg\",\"image_url\":\"http://xb36.yoozhi.cn/uploads/Access/34/7c874f67a118edc34cf26c61a0d72af4.jpg\"}"
}


/access/user/list
{
  "target_id": 34,
  "msg_type": 300,
  "success": true,
  "describe": "http",
  "content": "{\"uuid\":\"5EBF537D-700B-4F69-B469-ABC720B2180B\",\"UserInfoSearchCond\":{\"searchID\":\"C7E71364-4560-0001-6EDD-16ED17B01CCD\",\"searchResultPosition\":0,\"maxResults\":100}}"
}


/access/device/list
{
  "target_id": 34,
  "msg_type": 300,
  "success": true,
  "describe": "http",
  "content": "{\"SearchDescription\":{\"position\":0,\"maxResult\":100,\"Filter\":{\"key\":\"\",\"devType\":\"\",\"protocolType\":[\"ehomeV5\"],\"devStatus\":[\"online\",\"offline\"]}}}"
}

/access/device/add
{
  "target_id": 34,
  "msg_type": 100,
  "success": true,
  "describe": "http",
  "content": "{\"ehome_id\":\"100008\",\"ehome_key\":\"tx123456\",\"dev_name\":\"庆阳测试机\"}"
}
