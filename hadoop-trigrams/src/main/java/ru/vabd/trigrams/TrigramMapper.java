package ru.vabd.trigrams;

import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class TrigramMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text trigram = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String[] words = value.toString().toUpperCase(Locale.ROOT).split("[^\\p{L}]+");
        for (String word : words) {
            if (word.length() >= 3) {
                for (int i = 0; i <= word.length() - 3; i++) {
                    trigram.set(word.substring(i, i + 3));
                    context.write(trigram, ONE);
                }
            }
        }
    }
}