package ru.vabd.trigrams;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.parquet.hadoop.example.ExampleOutputFormat;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

public class TrigramCount extends Configured implements Tool {

    private static final String PARQUET_SCHEMA =
            "message trigrams { "
                    + "required binary trigram (UTF8); "
                    + "required int32 count; "
                    + "}";

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: ru.vabd.trigrams.TrigramCount <input path> <output path>");
            return -1;
        }

        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Trigram Count Parquet");
        job.setJarByClass(TrigramCount.class);

        job.setMapperClass(TrigramMapper.class);
        job.setCombinerClass(TrigramReducer.class);
        job.setReducerClass(TrigramParquetReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);

        job.setOutputFormatClass(ExampleOutputFormat.class);
        MessageType schema = MessageTypeParser.parseMessageType(PARQUET_SCHEMA);
        ExampleOutputFormat.setSchema(job, schema);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new TrigramCount(), args);
        System.exit(exitCode);
    }
}