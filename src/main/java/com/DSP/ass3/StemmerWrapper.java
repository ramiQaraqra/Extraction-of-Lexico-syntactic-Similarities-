package com.DSP.ass3;

public class StemmerWrapper {
    public static String stem(String word) {
        if (word == null || word.isEmpty()) return "";
        Stemmer s = new Stemmer();
        // The provided Stemmer requires char-by-char addition
        for (char c : word.toLowerCase().toCharArray()) {
            if (Character.isLetter(c)) {
                s.add(c);
            }
        }
        s.stem();
        return s.toString();
    }
}