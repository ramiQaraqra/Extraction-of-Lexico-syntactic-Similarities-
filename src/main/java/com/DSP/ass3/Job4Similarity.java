package com.DSP.ass3;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.fs.Path;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.*;

public class Job4Similarity {

    // --- MAPPER ---
    public static class SimMapper extends Mapper<LongWritable, Text, Text, Text> {
        private Map<String, List<Integer>> pathRegistry = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] files = context.getCacheFiles();
            if (files == null || files.length == 0) throw new IOException("ERROR: No Cache files found!");

            int idCounter = 0;
            for (URI uri : files) {
                Path path = new Path(uri.getPath());
                String filename = path.getName(); 
                
                try (BufferedReader br = new BufferedReader(new FileReader(filename))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] cols = line.split("\t");
                        if (cols.length < 2) continue;
                        
                        String p1 = normalize(cols[0]);
                        String p2 = normalize(cols[1]);

                        if(!p1.isEmpty()) pathRegistry.computeIfAbsent(p1, k -> new ArrayList<>()).add(idCounter);
                        if(!p2.isEmpty()) pathRegistry.computeIfAbsent(p2, k -> new ArrayList<>()).add(idCounter);
                        idCounter++;
                    }
                }
            }
        }

        private String normalize(String query) {
            String[] tokens = query.split(" ");
            if (tokens.length < 2) return ""; 
            String verb = StemmerWrapper.stem(tokens[1]);
            String relY = (tokens.length > 3) ? "prep_" + tokens[2] : "dobj";
            return "nsubj:V:" + verb + ":" + relY;
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            if (parts.length < 4) return;
            
            String corpusPath = parts[0]; 

            if (pathRegistry.containsKey(corpusPath)) {
                for (int id : pathRegistry.get(corpusPath)) {
                    context.write(new Text(String.valueOf(id)), value);
                }
            }
        }
    }

    // --- REDUCER ---
    public static class SimReducer extends Reducer<Text, Text, Text, DoubleWritable> {
        
        private Map<String, PairMeta> pairInfo = new HashMap<>();

        class PairMeta {
            String s1, s2;
            int label;
            PairMeta(String a, String b, int l) { s1=a; s2=b; label=l; }
        }

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] files = context.getCacheFiles();
            int idCounter = 0;
            
            for (URI uri : files) {
                Path path = new Path(uri.getPath());
                String filename = path.getName().toLowerCase(); // Normalize filename
                
                // LOGIC: 1 for Positive, 0 for Negative
                int currentLabel = 0;
                if (filename.contains("pos")) {
                    currentLabel = 1;
                } else if (filename.contains("neg")) {
                    currentLabel = 0;
                }

                try (BufferedReader br = new BufferedReader(new FileReader(path.getName()))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] cols = line.split("\t");
                        if (cols.length < 2) continue;
                        
                        // Store: OriginalString1, OriginalString2, Label (1 or 0)
                        pairInfo.put(String.valueOf(idCounter), new PairMeta(cols[0], cols[1], currentLabel));
                        idCounter++;
                    }
                }
            }
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            Map<String, Map<String, Double>> p1 = new HashMap<>();
            Map<String, Map<String, Double>> p2 = new HashMap<>();
            
            String id = key.toString();
            PairMeta meta = pairInfo.get(id);
            if (meta == null) return;

            // Re-normalize original strings to match corpus keys
            String norm1 = normalize(meta.s1);
            
            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                String path = parts[0];
                String slot = parts[1];
                String word = parts[2];
                double mi = Double.parseDouble(parts[3]);
                if (mi <= 0) continue;
                if (path.equals(norm1)) {
                    p1.computeIfAbsent(slot, k -> new HashMap<>()).put(word, mi);
                } else {
                    p2.computeIfAbsent(slot, k -> new HashMap<>()).put(word, mi);
                }
            }

            double simX = calcSim(p1.get("SlotX"), p2.get("SlotX"));
            double simY = calcSim(p1.get("SlotY"), p2.get("SlotY"));
            double score = Math.sqrt(simX * simY);
            
            // OUTPUT: Path1 \t Path2 \t Score \t Label
            // Label is explicitly passed from the meta object we created in setup()
            String outKey = meta.s1 + "\t" + meta.s2 + "\t" + score + "\t" + meta.label;
            
            context.write(new Text(outKey), null);
        }

        private String normalize(String query) {
            String[] tokens = query.split(" ");
            if (tokens.length < 2) return "";
            String verb = StemmerWrapper.stem(tokens[1]);
            String relY = (tokens.length > 3) ? "prep_" + tokens[2] : "dobj";
            return "nsubj:V:" + verb + ":" + relY;
        }

        private double calcSim(Map<String, Double> m1, Map<String, Double> m2) {
            if (m1 == null || m2 == null) return 0.0;
            double num = 0.0, den1 = 0.0, den2 = 0.0;
            for (double v : m1.values()) den1 += v;
            for (double v : m2.values()) den2 += v;
            if (den1 + den2 <= 0.0) return 0.0;
            for (String w : m1.keySet()) {
                if (m2.containsKey(w)) num += (m1.get(w) + m2.get(w));
            }
            return (den1 + den2 == 0) ? 0.0 : num / (den1 + den2);
        }
    }
}