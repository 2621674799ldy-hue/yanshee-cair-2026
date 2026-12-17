#!/usr/bin/python3
  # -*- coding: utf-8 -*-

import YanAPI

if __name__ == '__main__':
      # 1. 先删除所有旧的样本
      print("删除旧样本...")
      YanAPI.delete_vision_photo_sample("6.jpg")
      YanAPI.delete_vision_photo_sample("8.jpg")
      YanAPI.delete_vision_photo_sample("9.jpg")
      YanAPI.delete_vision_photo_sample("1.jpg")
      YanAPI.delete_vision_photo_sample("2.jpg")
      YanAPI.delete_vision_photo_sample("3.jpg")
      YanAPI.delete_vision_photo_sample("66.jpg")
      YanAPI.delete_vision_photo_sample("88.jpg")
      print("旧样本已删除")

      # 2. 重新上传新的样本照片
      print("上传新样本...")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/Amy.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/James.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/Martin.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/Michael.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/内西.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/西蒙.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/Simon1.jpg")
      YanAPI.upload_vision_photo_sample("/home/pi/Desktop/pt/Tom.jpg")
      # 3. 重新设置新标签
      print("设置新标签...")
      YanAPI.set_vision_tag(["Amy.jpg"], "Amy")
      YanAPI.set_vision_tag(["James.jpg"], "James")
      YanAPI.set_vision_tag(["Martin.jpg"], "Martin")
      YanAPI.set_vision_tag(["Michael.jpg"], "Michael")
      YanAPI.set_vision_tag(["内西.jpg"], "内西")
      YanAPI.set_vision_tag(["西蒙.jpg"], "西蒙")
      YanAPI.set_vision_tag(["Simon1.jpg"], "Simon1")
      YanAPI.set_vision_tag(["Tom.jpg"], "Tom")

      print("完成！现在开始识别...")

      # 4. 开始识别
      YanAPI.start_vision_recognition()