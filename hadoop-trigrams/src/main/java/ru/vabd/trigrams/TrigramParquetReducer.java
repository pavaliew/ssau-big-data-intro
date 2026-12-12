package ru.vabd.trigrams;

import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.GroupWriteSupport;

public class TrigramParquetReducer extends Reducer<Text, IntWritable, Void, Group> {

    private SimpleGroupFactory factory;

    @Override
    protected void setup(Context context) {
        factory = new SimpleGroupFactory(GroupWriteSupport.getSchema(context.getConfiguration()));
    }

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        int sum = 0;
        for (IntWritable val : values) {
            sum += val.get();
        }
        Group group = factory.newGroup()
                .append("trigram", key.toString())
                .append("count", sum);
        context.write(null, group);
    }
}