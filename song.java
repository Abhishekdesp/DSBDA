package musicpkg;

import java.io.IOException;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class song {

	public static class MusicMapper extends Mapper<Object,Text,Text,Text>
	{
		public void map(Object key,Text value,Context context) throws IOException,InterruptedException
		{
			String line=value.toString();
			
			if(line.startsWith("UserId"))
			{
				return;
			}
			String parts[]=line.split(",");
			
			String userId=parts[0];
			String trackId=parts[1];
			String shared=parts[2];
			
			context.write(new Text(trackId),new Text(userId+":"+shared));
		}
	}
	
	public static class MusicReducer extends Reducer<Text,Text,Text,Text>
	{
		public void reduce(Text key,Iterable<Text> values,Context context) throws IOException,InterruptedException
		{
			HashSet<String> users=new HashSet<String>();
			
			int sharedCount=0;
			
			for(Text val:values)
			{
				String data[]=val.toString().split(":");
				String userid=data[0];
				String shared=data[1];
				
				users.add(userid);
				
				if(shared.equals("1"))
				{
					sharedCount++;
				}
			}
			
			String result="Unique Listeners="+users.size()+",SharedCount= "+sharedCount;
			
			context.write(key, new Text(result));
		}
	}
	
	public static void main(String args[]) throws Exception
	{	
		Configuration conf=new Configuration();
		Job job=Job.getInstance(conf,"Music");
		
		job.setJarByClass(song.class);
		
		job.setMapperClass(MusicMapper.class);
		
		job.setReducerClass(MusicReducer.class);
		
		job.setOutputKeyClass(Text.class);
		
		job.setOutputValueClass(Text.class);
		
		FileInputFormat.addInputPath(job, new Path(args[0]));
		
		FileOutputFormat.setOutputPath(job, new Path(args[1]));
		
		System.exit(job.waitForCompletion(true)?0:1);
	}
}
