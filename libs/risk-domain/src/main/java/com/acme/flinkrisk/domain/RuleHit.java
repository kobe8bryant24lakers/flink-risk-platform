package com.acme.flinkrisk.domain;

import java.io.Serializable;

public record RuleHit(String ruleName, int score, String reason) implements Serializable {
}
