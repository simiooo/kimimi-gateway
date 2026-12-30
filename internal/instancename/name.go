package instancename

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
)

var zhAdjectives = []string{
	"青柠", "松风", "银杏", "海雾", "星芒", "竹影", "云朵", "琥珀",
	"星河", "远山", "晴川", "月白", "木棉", "溪石", "晚风", "微光",
	"白桦", "浅滩", "流萤", "雪松", "暖沙", "蓝湖", "橙花", "雨桐",
	"金穗", "春涧", "珊瑚", "青禾", "夕照", "晨露", "山岚", "石楠",
}

var zhNouns = []string{
	"书房", "小屋", "工坊", "工作台", "岛屿", "灯塔", "温室", "阁楼",
	"驿站", "营地", "船坞", "果园", "书屋", "客厅", "画坊", "茶室",
	"花园", "木坊", "码头", "灯台", "小院", "长廊", "云台", "竹庐",
}

var enAdjectives = []string{
	"Lime", "Pine", "Ginkgo", "Mist", "Stellar", "Bamboo", "Cloud", "Amber",
	"Galaxy", "Distant", "Clear", "Moon", "Cotton", "Creek", "Evening", "Glimmer",
	"Birch", "Shallow", "Firefly", "Cedar", "Warm", "Blue", "Orange", "Rain",
	"Golden", "Spring", "Coral", "Green", "Sunset", "Morning", "Mountain", "Heather",
}

var enNouns = []string{
	"Study", "Cabin", "Workshop", "Workbench", "Island", "Lighthouse", "Greenhouse", "Attic",
	"Station", "Camp", "Dock", "Orchard", "Library", "LivingRoom", "Studio", "TeaRoom",
	"Garden", "Woodshop", "Pier", "Lantern", "Courtyard", "Gallery", "Terrace", "Hut",
}

// DisplayName returns a deterministic, non-sensitive display name derived only
// from instanceID, in Chinese.
func DisplayName(instanceID string) string {
	sum := sha256.Sum256([]byte(instanceID))
	adjIdx := binary.BigEndian.Uint32(sum[0:4]) % uint32(len(zhAdjectives))
	nounIdx := binary.BigEndian.Uint32(sum[4:8]) % uint32(len(zhNouns))
	suffix := strings.ToUpper(fmt.Sprintf("%02X%02X", sum[8], sum[9]))
	return zhAdjectives[adjIdx] + zhNouns[nounIdx] + "·" + suffix
}

// DisplayNameForLang returns the deterministic display name in English when
// en is true, and in Chinese otherwise.
func DisplayNameForLang(instanceID string, en bool) string {
	if !en {
		return DisplayName(instanceID)
	}
	sum := sha256.Sum256([]byte(instanceID))
	adjIdx := binary.BigEndian.Uint32(sum[0:4]) % uint32(len(enAdjectives))
	nounIdx := binary.BigEndian.Uint32(sum[4:8]) % uint32(len(enNouns))
	suffix := strings.ToUpper(fmt.Sprintf("%02X%02X", sum[8], sum[9]))
	return enAdjectives[adjIdx] + " " + enNouns[nounIdx] + "·" + suffix
}
