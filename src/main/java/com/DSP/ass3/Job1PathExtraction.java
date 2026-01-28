package com.DSP.ass3;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class Job1PathExtraction {

    public static class PathExtractionMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private final static IntWritable ONE = new IntWritable(1);
        private Text outputKey = new Text();
        
        private static final Set<String> AUX = new HashSet<>(Arrays.asList(
            "be", "is", "are", "was", "were", "am", "been", "being", "do", "does", "did", "have", "has", "had"
        ));

        class SlotY {
            String relation;
            String word;
            SlotY(String r, String w) { this.relation = r; this.word = w; }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] lineParts = value.toString().split("\t");
            if (lineParts.length < 2) return;
            String ngram = lineParts[1];
            String[] rawTokens = ngram.split(" "); 
            
            int len = rawTokens.length;
            String[] words = new String[len];
            String[] posTags = new String[len];
            String[] deps = new String[len];
            int[] heads = new int[len];

            int rootIndex = -1; 
            String rootWord = "";

            // 1. Parse tokens safely
            for (int i = 0; i < len; i++) {
                String token = rawTokens[i];
                int lastSlash = token.lastIndexOf('/');
                if (lastSlash == -1) return;
                try {
                    heads[i] = Integer.parseInt(token.substring(lastSlash + 1));
                } catch (NumberFormatException e) { return; }

                String sub1 = token.substring(0, lastSlash);
                int secondLastSlash = sub1.lastIndexOf('/');
                if (secondLastSlash == -1) return;
                deps[i] = sub1.substring(secondLastSlash + 1);

                String sub2 = sub1.substring(0, secondLastSlash);
                int thirdLastSlash = sub2.lastIndexOf('/');
                if (thirdLastSlash == -1) return;
                posTags[i] = sub2.substring(thirdLastSlash + 1);

                words[i] = sub2.substring(0, thirdLastSlash);

                if (heads[i] == 0) {
                    rootIndex = i + 1;
                    rootWord = words[i];
                    if (!posTags[i].startsWith("V") || AUX.contains(rootWord.toLowerCase())) return;
                }
            }

            if (rootIndex == -1) return;
            String stemmedHead = StemmerWrapper.stem(rootWord);

            String relX = null;
            String wordX = null;
            
            // USE A LIST to store all potential Y slots
            // 2. Identify Slots
            List<SlotY> ySlots = new ArrayList<>();
            for (int i = 0; i < len; i++) {
                if (!posTags[i].startsWith("N")) continue;

                String relation = null;
                if (heads[i] == rootIndex) {
                    relation = deps[i];
                }
                else if (heads[i] > 0 && heads[i] <= len) {
                    int parentIdx = heads[i] - 1;
                    if (heads[parentIdx] == rootIndex && 
                       (posTags[parentIdx].equals("IN") || posTags[parentIdx].equals("TO"))) {
                        relation = "prep_" + words[parentIdx].toLowerCase();
                    }
                }

                if (relation != null) {
                    String stemmedNoun = StemmerWrapper.stem(words[i]);
                    
                    if (relation.contains("subj")) {
                        // Usually only one subject, but if multiple, last one wins (acceptable simplification)
                        relX = relation;
                        wordX = stemmedNoun;
                    } else {
                        // Collect ALL objects/prepositions
                        ySlots.add(new SlotY(relation, stemmedNoun));
                    }
                }
            }

            if (relX != null && !ySlots.isEmpty()) {
                for (SlotY y : ySlots) {
                    String path = relX + ":V:" + stemmedHead + ":" + y.relation;

                    outputKey.set(path + "\tSlotX\t" + wordX);
                    context.write(outputKey, ONE);

                    outputKey.set(path + "\tSlotY\t" + y.word);
                    context.write(outputKey, ONE);
                }
            }
        }
    }

    public static class PathExtractionReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) sum += v.get();
            context.write(key, new IntWritable(sum));
        }
    }
}