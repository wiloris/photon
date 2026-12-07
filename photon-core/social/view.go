package social

// SourceInfo is a read-time projection. Source is the navigation target; Avatar
// describes an existing authorized avatar/media action, never a bypass URL.
type SourceInfo struct {
	Source   Source          `json:"source"`
	Name     string          `json:"name"`
	Username string          `json:"username,omitempty"`
	Avatar   AvatarReference `json:"avatar"`
}
type AvatarReference struct {
	Action   int32  `json:"action"`
	SourceID string `json:"source_id"`
	MediaID  string `json:"media_id,omitempty"`
	Version  int64  `json:"version,omitempty"`
}

// RepostView contains original attribution only when the server confirms access.
type RepostView struct {
	Status   string          `json:"status"`
	Original *RepostOriginal `json:"original,omitempty"`
	Parent   *PostAddress    `json:"parent,omitempty"`
}

type RepostOriginal struct {
	PostAddress
	SourceInfo SourceInfo `json:"source_info"`
}

// Present adds current source identity to a response without changing the stored
// publication. Profile/group renames therefore need no publication rewrites.
func Present(value any, info SourceInfo) any {
	switch v := value.(type) {
	case Post:
		v.SourceInfo = &info
		return v
	case Page:
		for i := range v.Posts {
			v.Posts[i].SourceInfo = &info
		}
		return v
	default:
		return value
	}
}
