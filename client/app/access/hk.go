package access

import (
	"HttpToTcp/proto"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

const (
	DefaultBaseURL     = "http://127.0.0.1:7759"
	DefaultUsername    = "admin"
	DefaultPassword    = "tongxu@1"
	DefaultDevPasswd   = "tongxu@1"
	DefaultFaceLibType = "blackFD"
	DefaultFDID        = "1"
	maxFaceImageBytes  = 5 << 20 // 5MB 上限，按设备规格调整
)

type DigestClient struct {
	BaseURL    string
	Username   string
	Password   string
	DevPasswd  string
	HTTPClient *http.Client
	nc         atomic.Uint64
}

func NewDigestClient(baseURL, username, password string) *DigestClient {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = DefaultBaseURL
	}
	if strings.TrimSpace(username) == "" {
		username = DefaultUsername
	}
	if strings.TrimSpace(password) == "" {
		password = DefaultPassword
	}
	return &DigestClient{
		BaseURL:   strings.TrimRight(baseURL, "/"),
		Username:  username,
		Password:  password,
		DevPasswd: DefaultDevPasswd,
		HTTPClient: &http.Client{
			Timeout: 45 * time.Second,
		},
	}
}

func requireUUID(uuid string) (string, error) {
	u := strings.TrimSpace(uuid)
	if u == "" {
		return "", errors.New("missing uuid")
	}
	return u, nil
}

func detectImageMimeAndExt(imgBytes []byte) (mimeType, ext string) {
	if len(imgBytes) >= 3 && imgBytes[0] == 0xFF && imgBytes[1] == 0xD8 && imgBytes[2] == 0xFF {
		return "image/jpeg", ".jpg"
	}
	if len(imgBytes) >= 8 &&
		imgBytes[0] == 0x89 && imgBytes[1] == 0x50 && imgBytes[2] == 0x4E && imgBytes[3] == 0x47 &&
		imgBytes[4] == 0x0D && imgBytes[5] == 0x0A && imgBytes[6] == 0x1A && imgBytes[7] == 0x0A {
		return "image/png", ".png"
	}
	return "application/octet-stream", ".bin"
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func randomCNonce() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func parseDigestChallenge(header string) map[string]string {
	out := make(map[string]string)
	re := regexp.MustCompile(`([a-zA-Z0-9_-]+)=(?:"([^"]*)"|([^,\s]+))`)
	for _, m := range re.FindAllStringSubmatch(header, -1) {
		val := m[2]
		if val == "" {
			val = m[3]
		}
		out[strings.ToLower(m[1])] = val
	}
	return out
}

func (h *DigestClient) buildDigestHeader(method, uri string, challenge map[string]string) string {
	realm := challenge["realm"]
	nonce := challenge["nonce"]
	qop := challenge["qop"]
	opaque := challenge["opaque"]

	ha1 := md5Hex(h.Username + ":" + realm + ":" + h.Password)
	ha2 := md5Hex(method + ":" + uri)

	nc := fmt.Sprintf("%08x", h.nc.Add(1))
	cnonce := randomCNonce()

	var response string
	if strings.Contains(qop, "auth") {
		response = md5Hex(ha1 + ":" + nonce + ":" + nc + ":" + cnonce + ":auth:" + ha2)
	} else {
		response = md5Hex(ha1 + ":" + nonce + ":" + ha2)
	}

	parts := []string{
		fmt.Sprintf(`username="%s"`, h.Username),
		fmt.Sprintf(`realm="%s"`, realm),
		fmt.Sprintf(`nonce="%s"`, nonce),
		fmt.Sprintf(`uri="%s"`, uri),
		fmt.Sprintf(`response="%s"`, response),
	}
	if strings.Contains(qop, "auth") {
		parts = append(parts, `qop=auth`, fmt.Sprintf("nc=%s", nc), fmt.Sprintf(`cnonce="%s"`, cnonce))
	}
	if opaque != "" {
		parts = append(parts, fmt.Sprintf(`opaque="%s"`, opaque))
	}
	return "Digest " + strings.Join(parts, ", ")
}

func (h *DigestClient) DoDigest(ctx context.Context, method, uriPath string, body []byte, contentType string) ([]byte, error) {
	if !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	fullURL := h.BaseURL + uriPath
	method = strings.ToUpper(method)

	// 1. 首次请求拿 401 WWW-Authenticate Digest 挑战
	req1, err := http.NewRequestWithContext(ctx, method, fullURL, nil)
	if err != nil {
		return nil, err
	}
	req1.Header.Set("Content-Type", "application/json")
	req1.ContentLength = 0

	resp1, err := h.HTTPClient.Do(req1)
	if err != nil {
		return nil, fmt.Errorf("digest first request error: %w", err)
	}
	defer resp1.Body.Close()

	if resp1.StatusCode != http.StatusUnauthorized {
		out, err := io.ReadAll(resp1.Body)
		if err != nil {
			return nil, err
		}
		if resp1.StatusCode >= 300 {
			return out, fmt.Errorf("http %d: %s", resp1.StatusCode, string(out))
		}
		return out, nil
	}

	authHeader := resp1.Header.Get("WWW-Authenticate")
	if !strings.Contains(strings.ToLower(authHeader), "digest") {
		return nil, errors.New("digest auth header missing")
	}
	challenge := parseDigestChallenge(authHeader)

	// 2. 带 Digest Authorization 发送正式请求
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req2, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}
	if contentType == "" && len(body) > 0 {
		contentType = "application/json"
	}
	if contentType != "" {
		req2.Header.Set("Content-Type", contentType)
	}
	req2.Header.Set("Authorization", h.buildDigestHeader(method, uriPath, challenge))

	resp2, err := h.HTTPClient.Do(req2)
	if err != nil {
		return nil, fmt.Errorf("digest second request error: %w", err)
	}
	defer resp2.Body.Close()

	out, err := io.ReadAll(resp2.Body)
	if err != nil {
		return nil, err
	}
	if resp2.StatusCode >= 300 {
		return out, fmt.Errorf("digest http %d: %s", resp2.StatusCode, string(out))
	}
	return out, nil
}

func (h *DigestClient) DeviceList(ctx context.Context, key string, position, maxResult int) ([]byte, error) {
	payload := map[string]any{
		"SearchDescription": map[string]any{
			"position":  position,
			"maxResult": maxResult,
			"Filter": map[string]any{
				"key":          key,
				"devType":      "",
				"protocolType": []string{"ehomeV5"},
				"devStatus":    []string{"online", "offline"},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return h.DoDigest(ctx, http.MethodPost, "/ISAPI/ContentMgmt/DeviceMgmt/deviceList?format=json", raw, "application/json")
}

func (h *DigestClient) AddDevice(ctx context.Context, ehomeID, ehomeKey, devName string) ([]byte, error) {
	devPasswd := h.DevPasswd
	if devPasswd == "" {
		devPasswd = DefaultDevPasswd
	}
	payload := map[string]any{
		"DeviceInList": []map[string]any{
			{
				"Device": map[string]any{
					"protocolType": "ehomeV5",
					"EhomeParams": map[string]any{
						"EhomeID":  ehomeID,
						"EhomeKey": ehomeKey,
						"password": devPasswd,
					},
					"devName": devName,
					"devType": "AccessControl",
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return h.DoDigest(ctx, http.MethodPost, "/ISAPI/ContentMgmt/DeviceMgmt/addDevice?format=json", raw, "application/json")
}

func (h *DigestClient) DelDevice(ctx context.Context, uuid string) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"DevIndexList": []string{devUUID},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return h.DoDigest(ctx, http.MethodPost, "/ISAPI/ContentMgmt/DeviceMgmt/delDevice?format=json", raw, "application/json")
}

func (h *DigestClient) AddHTTPHost(ctx context.Context, uuid, host, notifyURL string, portNo int) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	if portNo == 0 {
		portNo = 80
	}
	payload := map[string]any{
		"HttpHostNotificationList": []map[string]any{
			{
				"HttpHostNotification": map[string]any{
					"id":                   "2",
					"url":                  notifyURL,
					"protocolType":         "HTTP",
					"addressingFormatType": "hostname",
					"hostName":             host,
					"portNo":               portNo,
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	uri := "/ISAPI/Event/notification/httpHosts?format=json&devIndex=" + devUUID
	return h.DoDigest(ctx, http.MethodPost, uri, raw, "application/json")
}

func (h *DigestClient) ListUser(ctx context.Context, uuid string, searchResultPosition, maxResults int) ([]byte, error) {
	if searchResultPosition < 0 {
		searchResultPosition = 0
	}
	if maxResults <= 0 {
		maxResults = 32
	}

	payload := map[string]any{
		"UserInfoSearchCond": map[string]any{
			"searchID":             fmt.Sprintf("%d", time.Now().UnixNano()),
			"searchResultPosition": searchResultPosition,
			"maxResults":           maxResults,
		},
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	path := fmt.Sprintf("/ISAPI/AccessControl/UserInfo/Search?format=json&devIndex=%s", url.QueryEscape(strings.TrimSpace(uuid)))
	return h.DoDigest(ctx, http.MethodPost, path, raw, "application/json")
}

func (h *DigestClient) UserSave(ctx context.Context, employeeNo, name, uuid string) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	oneYearLater := now.AddDate(1, 0, 0)
	payload := map[string]any{
		"UserInfo": []map[string]any{
			{
				"employeeNo": employeeNo,
				"name":       name,
				"Valid": map[string]any{
					"enable":    true,
					"beginTime": now.Format("2006-01-02T15:04:05"),
					"endTime":   oneYearLater.Format("2006-01-02T15:04:05"),
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	uri := "/ISAPI/AccessControl/UserInfo/Record?format=json&devIndex=" + devUUID
	out, err := h.DoDigest(ctx, http.MethodPost, uri, raw, "application/json")
	if err != nil {
		log.Printf("[hk.UserSave] failed devIndex=%s employeeNo=%s err=%v", devUUID, employeeNo, err)
		return out, err
	}
	log.Printf("[hk.UserSave] ok devIndex=%s employeeNo=%s", devUUID, employeeNo)
	return out, nil
}

func (h *DigestClient) UserDelete(ctx context.Context, employeeNos []string, uuid string) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]string, 0, len(employeeNos))
	for _, no := range employeeNos {
		list = append(list, map[string]string{"employeeNo": no})
	}
	payload := map[string]any{
		"UserInfoDetail": map[string]any{
			"mode":           "byEmployeeNo",
			"EmployeeNoList": list,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	uri := "/ISAPI/AccessControl/UserInfoDetail/Delete?format=json&devIndex=" + devUUID
	return h.DoDigest(ctx, http.MethodPut, uri, raw, "application/json")
}

func (h *DigestClient) FDdel(ctx context.Context, employeeNo, uuid string) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"FaceInfoDelCond": map[string]any{
			"EmployeeNoList": []map[string]string{
				{"employeeNo": employeeNo},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	uri := "/ISAPI/Intelligent/FDLib/FDSearch/Delete?format=json&devIndex=" + devUUID
	return h.DoDigest(ctx, http.MethodPut, uri, raw, "application/json")
}

func (h *DigestClient) SaveFaceMultipart(ctx context.Context, employeeNo, uuid, contentType string, multipartBody []byte) ([]byte, error) {
	_ = employeeNo
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	uri := "/ISAPI/Intelligent/FDLib/FaceDataRecord?format=json&devIndex=" + devUUID
	return h.DoDigest(ctx, http.MethodPost, uri, multipartBody, contentType)
}

func (h *DigestClient) SaveFace(ctx context.Context, employeeNo, uuid, fileName string, imgBytes []byte) ([]byte, error) {
	devUUID, err := requireUUID(uuid)
	if err != nil {
		return nil, err
	}
	mimeType, detectedExt := detectImageMimeAndExt(imgBytes)
	if mimeType == "application/octet-stream" {
		return nil, fmt.Errorf("invalid image format, bytes=%d", len(imgBytes))
	}

	if strings.TrimSpace(fileName) == "" {
		fileName = employeeNo + detectedExt
	}

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)

	faceJSON, err := json.Marshal(map[string]any{
		"FaceInfo": map[string]any{
			"employeeNo":  employeeNo,
			"faceLibType": DefaultFaceLibType,
			"FDID":        DefaultFDID,
			"FPID":        employeeNo,
		},
	})
	if err != nil {
		return nil, err
	}

	jsonHdr := make(textproto.MIMEHeader)
	jsonHdr.Set("Content-Disposition", `form-data; name="FaceDataRecord"`)
	jsonHdr.Set("Content-Type", "application/json")
	jsonPart, err := writer.CreatePart(jsonHdr)
	if err != nil {
		return nil, err
	}
	if _, err := jsonPart.Write(faceJSON); err != nil {
		return nil, err
	}

	imgHdr := make(textproto.MIMEHeader)
	imgHdr.Set("Content-Disposition", fmt.Sprintf(`form-data; name="FaceImage"; filename="%s"`, fileName))
	imgHdr.Set("Content-Type", mimeType)
	imgPart, err := writer.CreatePart(imgHdr)
	if err != nil {
		return nil, err
	}
	if _, err := imgPart.Write(imgBytes); err != nil {
		return nil, err
	}

	if err := writer.Close(); err != nil {
		return nil, err
	}

	out, err := h.SaveFaceMultipart(ctx, employeeNo, devUUID, writer.FormDataContentType(), buf.Bytes())
	if err != nil {
		log.Printf("[hk.SaveFace] failed devIndex=%s employeeNo=%s file=%s bytes=%d err=%v",
			devUUID, employeeNo, fileName, len(imgBytes), err)
		return out, err
	}
	log.Printf("[hk.SaveFace] ok devIndex=%s employeeNo=%s file=%s bytes=%d",
		devUUID, employeeNo, fileName, len(imgBytes))
	return out, nil
}

func (h *DigestClient) downloadImage(ctx context.Context, rawURL string) ([]byte, string, error) {
	u := strings.TrimSpace(rawURL)
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		return nil, "", errors.New("invalid image_url scheme")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}

	dlClient := &http.Client{Timeout: 15 * time.Second}
	resp, err := dlClient.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("download image failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("download image http %d", resp.StatusCode)
	}

	limited := io.LimitReader(resp.Body, maxFaceImageBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, "", err
	}
	if len(data) > maxFaceImageBytes {
		return nil, "", errors.New("image exceeds size limit")
	}

	_, ext := detectImageMimeAndExt(data)
	if ext == ".bin" {
		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if strings.Contains(ct, "png") {
			ext = ".png"
		} else {
			ext = ".jpg"
		}
	}
	return data, ext, nil
}

func extractHTTPPayloadBody(msg proto.BasisMessage) string {
	raw := strings.TrimSpace(msg.Content)
	var env struct {
		Path string `json:"path"`
		Body string `json:"body"`
	}
	if strings.HasPrefix(raw, "{") && json.Unmarshal([]byte(raw), &env) == nil && env.Path != "" {
		return strings.TrimSpace(env.Body)
	}
	return raw
}

func (h *DigestClient) AddDeviceHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var in struct {
		EhomeID  string `json:"ehome_id"`
		EhomeKey string `json:"ehome_key"`
		DevName  string `json:"dev_name"`
	}
	if err := json.Unmarshal([]byte(extractHTTPPayloadBody(msg)), &in); err != nil {
		return "", false, err.Error(), err
	}
	if in.EhomeID == "" || in.EhomeKey == "" || in.DevName == "" {
		err := errors.New("missing ehome_id, ehome_key or dev_name")
		return "", false, err.Error(), err
	}
	out, err := h.AddDevice(ctx, in.EhomeID, in.EhomeKey, in.DevName)
	if err != nil {
		return string(out), false, err.Error(), err
	}
	return string(out), true, "ok", nil
}

func (h *DigestClient) DelDeviceHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var in struct {
		UUID string `json:"uuid"`
	}
	if err := json.Unmarshal([]byte(extractHTTPPayloadBody(msg)), &in); err != nil {
		return "", false, err.Error(), err
	}
	devUUID, err := requireUUID(in.UUID)
	if err != nil {
		return "", false, err.Error(), err
	}
	out, err := h.DelDevice(ctx, devUUID)
	if err != nil {
		return string(out), false, err.Error(), err
	}
	return string(out), true, "ok", nil
}

func (h *DigestClient) SaveUserHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var in struct {
		EmployeeNo string `json:"employee_no"`
		Name       string `json:"name"`
		UUID       string `json:"uuid"`
	}
	if err := json.Unmarshal([]byte(extractHTTPPayloadBody(msg)), &in); err != nil {
		return "", false, err.Error(), err
	}
	if in.EmployeeNo == "" || in.Name == "" {
		err := errors.New("missing employee_no or name")
		return "", false, err.Error(), err
	}
	devUUID, err := requireUUID(in.UUID)
	if err != nil {
		return "", false, err.Error(), err
	}
	out, err := h.UserSave(ctx, in.EmployeeNo, in.Name, devUUID)
	if err != nil {
		return string(out), false, err.Error(), err
	}
	return string(out), true, "ok", nil
}

func (h *DigestClient) ListUserHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var env struct {
		Body string `json:"body"`
	}
	raw := strings.TrimSpace(msg.Content)
	if raw == "" || json.Unmarshal([]byte(raw), &env) != nil {
		return "", false, "invalid user list payload", fmt.Errorf("invalid user list payload")
	}

	payload := strings.TrimSpace(env.Body)
	if payload == "" {
		payload = raw
	}

	var req struct {
		UUID               string `json:"uuid"`
		UserInfoSearchCond struct {
			SearchID             string `json:"searchID"`
			SearchResultPosition int    `json:"searchResultPosition"`
			MaxResults           int    `json:"maxResults"`
		} `json:"UserInfoSearchCond"`
	}
	if json.Unmarshal([]byte(payload), &req) != nil {
		return "", false, "invalid user list body", fmt.Errorf("invalid user list body")
	}

	uuid := strings.TrimSpace(req.UUID)
	if uuid == "" {
		return "", false, "missing uuid", fmt.Errorf("missing uuid")
	}

	body, err := h.ListUser(ctx, uuid, req.UserInfoSearchCond.SearchResultPosition, req.UserInfoSearchCond.MaxResults)
	if err != nil {
		return "", false, "user list failed", err
	}
	return string(body), true, "", nil
}

func (h *DigestClient) SaveFaceHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var in struct {
		EmployeeNo string `json:"employee_no"`
		UUID       string `json:"uuid"`
		FileName   string `json:"file_name"`
		ImageURL   string `json:"image_url"`
		ImageB64   string `json:"image_base64"`
	}
	if err := json.Unmarshal([]byte(extractHTTPPayloadBody(msg)), &in); err != nil {
		return "", false, err.Error(), err
	}
	if in.EmployeeNo == "" {
		err := errors.New("missing employee_no")
		return "", false, err.Error(), err
	}
	devUUID, err := requireUUID(in.UUID)
	if err != nil {
		return "", false, err.Error(), err
	}

	var (
		imgBytes []byte
		ext      = ".jpg"
	)

	switch {
	case strings.TrimSpace(in.ImageURL) != "":
		imgBytes, ext, err = h.downloadImage(ctx, in.ImageURL)
		if err != nil {
			return "", false, err.Error(), err
		}
	case strings.TrimSpace(in.ImageB64) != "":
		rawB64 := strings.TrimSpace(in.ImageB64)
		if idx := strings.Index(rawB64, ","); idx != -1 && strings.Contains(rawB64[:idx], "base64") {
			rawB64 = rawB64[idx+1:]
		}
		imgBytes, err = base64.StdEncoding.DecodeString(rawB64)
		if err != nil {
			return "", false, err.Error(), err
		}
		_, ext = detectImageMimeAndExt(imgBytes)
	default:
		err := errors.New("missing image_url or image_base64")
		return "", false, err.Error(), err
	}

	fileName := strings.TrimSpace(in.FileName)
	if fileName == "" {
		fileName = in.EmployeeNo + ext
	}

	out, err := h.SaveFace(ctx, in.EmployeeNo, devUUID, fileName, imgBytes)
	if err != nil {
		return string(out), false, err.Error(), err
	}
	return string(out), true, "ok", nil
}

func (h *DigestClient) DelUserHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var in struct {
		EmployeeNo  string   `json:"employee_no"`
		EmployeeNos []string `json:"employee_nos"`
		UUID        string   `json:"uuid"`
	}
	if err := json.Unmarshal([]byte(extractHTTPPayloadBody(msg)), &in); err != nil {
		return "", false, err.Error(), err
	}

	devUUID, err := requireUUID(in.UUID)
	if err != nil {
		return "", false, err.Error(), err
	}

	nos := make([]string, 0, len(in.EmployeeNos)+1)
	if no := strings.TrimSpace(in.EmployeeNo); no != "" {
		nos = append(nos, no)
	}
	for _, no := range in.EmployeeNos {
		if s := strings.TrimSpace(no); s != "" {
			nos = append(nos, s)
		}
	}
	if len(nos) == 0 {
		err := errors.New("missing employee_no or employee_nos")
		return "", false, err.Error(), err
	}

	out, err := h.UserDelete(ctx, nos, devUUID)
	if err != nil {
		log.Printf("[hk.UserDelete] failed devIndex=%s nos=%v err=%v", devUUID, nos, err)
		return string(out), false, err.Error(), err
	}
	log.Printf("[hk.UserDelete] ok devIndex=%s nos=%v", devUUID, nos)
	return string(out), true, "ok", nil
}

type deviceListReq struct {
	Key       string `json:"key"`
	Position  int    `json:"position"`
	MaxResult int    `json:"maxResult"`
}

func (h *DigestClient) DeviceListHandler(ctx context.Context, msg proto.BasisMessage) (string, bool, string, error) {
	var req deviceListReq

	rawContent := strings.TrimSpace(msg.Content)
	if rawContent != "" {
		if err := json.Unmarshal([]byte(rawContent), &req); err != nil {
			// 兼容部分服务端直接把搜索关键字放在 Describe 或纯文本里的情况
			if strings.HasPrefix(rawContent, "{") {
				return "", false, "invalid device list payload", err
			}
			req.Key = rawContent
		}
	}

	if req.MaxResult <= 0 {
		req.MaxResult = 32
	}
	if req.Position < 0 {
		req.Position = 0
	}

	reqID := msg.ReqID
	if len(reqID) > 8 {
		reqID = reqID[:8]
	}

	body, err := h.DeviceList(ctx, req.Key, req.Position, req.MaxResult)
	if err != nil {
		log.Printf("[hk.DeviceList] req=%s key=%q pos=%d max=%d err=%v",
			reqID, req.Key, req.Position, req.MaxResult, err)
		return "", false, "device list failed", err
	}

	log.Printf("[hk.DeviceList] req=%s key=%q pos=%d max=%d bytes=%d",
		reqID, req.Key, req.Position, req.MaxResult, len(body))

	return string(body), true, "", nil
}
