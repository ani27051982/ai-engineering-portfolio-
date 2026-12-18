// Author: Animesh Kumar Dubey

package domain

import "testing"

func TestValidValues(t *testing.T) {
	for _, s := range Sentiments {
		if !ValidSentiment(s) {
			t.Fatal(s)
		}
	}
	if ValidSentiment("furious") || ValidCategory("weather") || !ValidCategory("billing") {
		t.Fatal("validation")
	}
}
