package truststore

import (
	"testing"
	"time"

	"github.com/wiloris/photon/photon-core/servertrust"
)

// Повреждённая или чужая запись свежести — пустое состояние (закрытый отказ: точка не свежа до получения
// статуса), а не ошибка открытия и не частично принятые данные. Сохранение и чтение годной записи —
// dispatcher.TestFresh_SurvivesRestart.
func TestDecodeFresh_CorruptIsEmpty(t *testing.T) {
	for name, raw := range map[string]string{
		"не JSON":             "{",
		"чужой формат":        `{"format":"x","revoked_keys":[]}`,
		"неизвестное поле":    `{"format":"` + FreshFormat + `","revoked_keys":[],"extra":1}`,
		"битое делегирование": `{"format":"` + FreshFormat + `","revoked_keys":[],"delegation_b64":"!!"}`,
	} {
		fs, del, err := DecodeFresh(nil, servertrust.State{}, []byte(raw), time.Now())
		if err == nil || fs.DVersion != 0 || fs.FreshEnv != nil || del != nil {
			t.Errorf("%s: %v %+v", name, err, fs)
		}
	}
	fs, _, err := DecodeFresh(nil, servertrust.State{}, nil, time.Now())
	if err != nil || fs.Revoked == nil {
		t.Fatalf("нет записи: %v", err)
	}
}

// Отзыв ключей F из записи сохраняется, даже если делегирование не прошло повторную проверку.
func TestDecodeFresh_RevokedSurvivesRejectedDelegation(t *testing.T) {
	id := "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	fs, _, _ := DecodeFresh(nil, servertrust.State{}, []byte(`{"format":"`+FreshFormat+`","revoked_keys":["`+id+`"]}`), time.Now())
	if !fs.Revoked[id] {
		t.Fatal("отзыв ключа F потерян при чтении")
	}
}
